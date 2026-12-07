use std::collections::HashSet;

use solana_pubkey::Pubkey;
use solana_transaction::versioned::VersionedTransaction;

pub fn is_tx_ofac_related(tx: &VersionedTransaction, ofac_addresses: &HashSet<Pubkey>) -> bool {
    tx.message
        .static_account_keys()
        .iter()
        .any(|acc| ofac_addresses.contains(acc))
        || tx.message.address_table_lookups().is_some_and(|tables| {
            tables
                .iter()
                .any(|t| ofac_addresses.contains(&t.account_key))
        })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use solana_hash::Hash;
    use solana_instruction::{AccountMeta, Instruction};
    use solana_keypair::Keypair;
    use solana_message::{
        v1::{self, TransactionConfig, MAX_TRANSACTION_SIZE, V1_PREFIX},
        VersionedMessage,
    };
    use solana_perf::packet::PACKET_DATA_SIZE;
    use solana_pubkey::Pubkey;
    use solana_signer::Signer;
    use solana_transaction::{versioned::VersionedTransaction, Transaction};

    use crate::{deserialize_transaction, ofac::is_tx_ofac_related};

    fn v1_tx(payer: &Keypair, account: Pubkey, data_len: usize) -> VersionedTransaction {
        let message = v1::Message::try_compile_with_config(
            &payer.pubkey(),
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &vec![7; data_len],
                vec![AccountMeta::new(account, false)],
            )],
            Hash::new_unique(),
            TransactionConfig::empty().with_compute_unit_limit(200_000),
        )
        .expect("compile v1 message");
        VersionedTransaction::try_new(VersionedMessage::V1(message), &[payer]).expect("valid tx")
    }

    #[test]
    fn test_ofac_filtering_legacy_and_v1() {
        let ofac_pubkey = Pubkey::new_unique();
        let ofac_addresses: HashSet<Pubkey> = HashSet::from_iter([ofac_pubkey]);
        let payer = Keypair::new();

        let random_tx = VersionedTransaction::from(Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[0],
                vec![AccountMeta::new_readonly(Pubkey::new_unique(), false)],
            )],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::default(),
        ));
        let ofac_tx = VersionedTransaction::from(Transaction::new_signed_with_payer(
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[0],
                vec![AccountMeta::new(ofac_pubkey, false)],
            )],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::default(),
        ));

        let random_wire = wincode::serialize(&random_tx).unwrap();
        let ofac_wire = wincode::serialize(&ofac_tx).unwrap();
        assert!(!is_tx_ofac_related(
            &deserialize_transaction(&random_wire).unwrap(),
            &ofac_addresses
        ));
        assert!(is_tx_ofac_related(
            &deserialize_transaction(&ofac_wire).unwrap(),
            &ofac_addresses
        ));

        let random_v1 = wincode::serialize(&v1_tx(&payer, Pubkey::new_unique(), 1)).unwrap();
        let ofac_v1 = wincode::serialize(&v1_tx(&payer, ofac_pubkey, 1)).unwrap();
        assert_eq!(random_v1[0], V1_PREFIX);
        assert_eq!(ofac_v1[0], V1_PREFIX);
        assert!(!is_tx_ofac_related(
            &deserialize_transaction(&random_v1).unwrap(),
            &ofac_addresses
        ));
        assert!(is_tx_ofac_related(
            &deserialize_transaction(&ofac_v1).unwrap(),
            &ofac_addresses
        ));
    }

    #[test]
    fn test_deserialize_v1_large_and_rejects_garbage() {
        let payer = Keypair::new();
        let tx = v1_tx(&payer, Pubkey::new_unique(), 3_000);
        let bytes = wincode::serialize(&tx).unwrap();
        assert!(bytes.len() > PACKET_DATA_SIZE && bytes.len() <= MAX_TRANSACTION_SIZE);
        assert_eq!(bytes[0], V1_PREFIX);
        assert_eq!(&bytes[bytes.len() - 64..], tx.signatures[0].as_ref());
        assert_eq!(deserialize_transaction(&bytes).unwrap(), tx);

        assert!(deserialize_transaction(&[]).is_none());
        assert!(deserialize_transaction(&[V1_PREFIX]).is_none());
        assert!(deserialize_transaction(&[0xff; 64]).is_none());
    }
}
