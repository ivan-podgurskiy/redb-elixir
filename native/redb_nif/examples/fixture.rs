// Independent reader/writer for the cross-language ExUnit test.
use redb::ReadableTable;
use redb::{
    Database, Durability, MultimapTableDefinition, ReadableDatabase, TableDefinition, TableError,
};

const DATA: TableDefinition<&[u8], &[u8]> = TableDefinition::new("Data");

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let mode = args.next().ok_or("missing mode")?;
    let path = args.next().ok_or("missing path")?;
    match mode.as_str() {
        "seed" => {
            let db = Database::create(path)?;
            let mut tx = db.try_begin_write()?;
            tx.set_durability(Durability::Immediate)?;
            tx.open_table(DATA)?
                .insert(&[0, 255][..], b"rust".as_slice())?;
            tx.open_table(DATA)?
                .insert(b"large".as_slice(), vec![1u8; 1048577].as_slice())?;
            tx.open_table(TableDefinition::<u64, u64>::new("Wrong"))?;
            tx.open_multimap_table(MultimapTableDefinition::<&[u8], &[u8]>::new("Multi"))?;
            tx.commit()?;
            db.close()?;
        }
        "verify" => {
            let db = Database::open(path)?;
            let tx = db.begin_read()?;
            assert_eq!(
                tx.open_table(DATA)?
                    .get(&[0, 255][..])?
                    .ok_or("missing value")?
                    .value(),
                b"elixir"
            );
            for name in ["Absent", "Checked", "RolledBack"] {
                assert!(matches!(
                    tx.open_table(TableDefinition::<&[u8], &[u8]>::new(name)),
                    Err(TableError::TableDoesNotExist(_))
                ));
            }
            drop(tx);
            db.close()?;
        }
        _ => return Err("unknown mode".into()),
    }
    Ok(())
}
