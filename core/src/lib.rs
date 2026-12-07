use std::{
    panic, process,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use log::error;
use solana_perf::packet::PacketBatch;
use solana_pubkey::{pubkey, Pubkey};
use solana_transaction::versioned::VersionedTransaction;

pub const VOTE_PROGRAM_ID: Pubkey = pubkey!("Vote111111111111111111111111111111111111111");

pub mod ofac;

/// Packet batches forwarded to the partner router.
pub type BankingPacketBatch = Arc<Vec<PacketBatch>>;

/// Decodes a legacy, v0 or v1 (SIMD-0385) transaction from its wire bytes.
///
/// Uses the wincode schema because the serde/bincode schema of `VersionedTransaction` cannot read
/// the v1 layout (version byte first, signatures last).
pub fn deserialize_transaction(data: &[u8]) -> Option<VersionedTransaction> {
    let tx: VersionedTransaction = wincode::deserialize_exact(data).ok()?;
    tx.sanitize().ok()?;
    Some(tx)
}

/// Strips credentials, path, query, and fragment from a URL for safe logging and metrics.
pub fn redact_url(url: &str) -> String {
    let (scheme, rest) = match url.split_once("://") {
        Some((s, r)) => (Some(s), r),
        None => (None, url),
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host_port = authority.rsplit('@').next().unwrap_or_default();
    match scheme {
        Some(s) => format!("{s}://{host_port}"),
        None => host_port.to_string(),
    }
}

/// Strips embedded URLs (e.g. `for url (https://...?api-key=...)`) from HTTP client errors.
pub fn sanitize_error_message(msg: &str) -> String {
    match msg.split_once(" for url (") {
        Some((prefix, _)) => format!("{prefix} (url redacted)"),
        None => msg.to_string(),
    }
}

/// Returns true if any top-level instruction invokes the Solana Vote program.
pub fn is_vote_transaction(tx: &VersionedTransaction) -> bool {
    let static_keys = tx.message.static_account_keys();
    tx.message.instructions().iter().any(|ix| {
        static_keys
            .get(usize::from(ix.program_id_index))
            .is_some_and(|program_id| *program_id == VOTE_PROGRAM_ID)
    })
}

/// Installs a panic hook that flips the returned exit flag before aborting the process.
pub fn graceful_panic() -> Arc<AtomicBool> {
    let exit = Arc::new(AtomicBool::new(false));
    let panic_hook = panic::take_hook();
    {
        let exit = exit.clone();
        panic::set_hook(Box::new(move |panic_info| {
            error!("process panicked: {}", panic_info);
            panic_hook(panic_info);
            if !exit.swap(true, Ordering::AcqRel) {
                std::thread::sleep(Duration::from_secs(5));
                process::exit(1);
            }
        }));
    }
    exit
}

#[cfg(test)]
mod tests {
    use solana_hash::Hash;
    use solana_instruction::{AccountMeta, Instruction};
    use solana_keypair::Keypair;
    use solana_message::{
        v0,
        v1::{self, TransactionConfig},
        VersionedMessage,
    };
    use solana_pubkey::Pubkey;
    use solana_signer::Signer;
    use solana_transaction::{versioned::VersionedTransaction, Transaction};

    use super::{
        deserialize_transaction, is_vote_transaction, redact_url, sanitize_error_message,
        VOTE_PROGRAM_ID,
    };

    #[test]
    fn test_redact_url_and_exact_deserialization() {
        assert_eq!(
            redact_url("https://user:p@ss@rpc.example.com:8899/v1/secret?api-key=abc#frag"),
            "https://rpc.example.com:8899"
        );
        assert_eq!(
            redact_url("wss://token@ws.example.com:8900/?key=123"),
            "wss://ws.example.com:8900"
        );
        assert_eq!(redact_url("http://[::1]:8899/secret"), "http://[::1]:8899");
        assert_eq!(redact_url("user:pass@host:1234/path"), "host:1234");
        assert_eq!(
            sanitize_error_message(
                "error sending request for url (https://rpc.example.com/?api-key=secret)"
            ),
            "error sending request (url redacted)"
        );
        assert_eq!(
            sanitize_error_message("connection refused"),
            "connection refused"
        );

        let payer = Keypair::new();
        let tx = VersionedTransaction::from(Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[1, 2, 3],
                vec![],
            )],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::new_unique(),
        ));
        let mut wire = wincode::serialize(&tx).unwrap();
        assert!(deserialize_transaction(&wire).is_some());
        wire.push(0x00);
        assert!(
            deserialize_transaction(&wire).is_none(),
            "trailing garbage bytes must be rejected"
        );
    }

    #[test]
    fn test_is_vote_transaction() {
        let payer = Keypair::new();
        let vote_account = Pubkey::new_unique();
        let vote_ix = Instruction::new_with_bytes(
            VOTE_PROGRAM_ID,
            &[0, 1, 2],
            vec![AccountMeta::new(vote_account, false)],
        );
        let non_vote_ix = Instruction::new_with_bytes(
            Pubkey::new_unique(),
            &[1],
            vec![AccountMeta::new(vote_account, false)],
        );

        let legacy_vote = VersionedTransaction::from(Transaction::new_signed_with_payer(
            &[non_vote_ix.clone(), vote_ix.clone()],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::new_unique(),
        ));
        assert!(is_vote_transaction(&legacy_vote));

        let legacy_non_vote = VersionedTransaction::from(Transaction::new_signed_with_payer(
            &[non_vote_ix.clone()],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::new_unique(),
        ));
        assert!(!is_vote_transaction(&legacy_non_vote));

        let v0_vote = VersionedTransaction::try_new(
            VersionedMessage::V0(
                v0::Message::try_compile(
                    &payer.pubkey(),
                    &[vote_ix.clone()],
                    &[],
                    Hash::new_unique(),
                )
                .unwrap(),
            ),
            &[&payer],
        )
        .unwrap();
        assert!(is_vote_transaction(&v0_vote));

        let v1_vote = VersionedTransaction::try_new(
            VersionedMessage::V1(
                v1::Message::try_compile_with_config(
                    &payer.pubkey(),
                    &[vote_ix],
                    Hash::new_unique(),
                    TransactionConfig::empty(),
                )
                .unwrap(),
            ),
            &[&payer],
        )
        .unwrap();
        assert!(is_vote_transaction(&v1_vote));

        let v1_non_vote = VersionedTransaction::try_new(
            VersionedMessage::V1(
                v1::Message::try_compile_with_config(
                    &payer.pubkey(),
                    &[non_vote_ix],
                    Hash::new_unique(),
                    TransactionConfig::empty(),
                )
                .unwrap(),
            ),
            &[&payer],
        )
        .unwrap();
        assert!(!is_vote_transaction(&v1_non_vote));
    }
}
