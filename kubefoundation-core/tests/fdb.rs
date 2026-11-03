use kubefoundation_core::fdb;

#[tokio::test]
async fn start_set_get_clear() {
    let (_network, db) = fdb::start("../var/fdb.cluster").unwrap();
    let trx = db.create_trx().unwrap();
    trx.set(b"kubefoundation:fdb_rs_test", b"hello");
    trx.commit().await.unwrap();

    let trx = db.create_trx().unwrap();
    let value = trx.get(b"kubefoundation:fdb_rs_test", false).await.unwrap();
    assert_eq!(value.as_deref(), Some(&b"hello"[..]));

    let trx = db.create_trx().unwrap();
    trx.clear(b"kubefoundation:fdb_rs_test");
    trx.commit().await.unwrap();

    let trx = db.create_trx().unwrap();
    let value = trx.get(b"kubefoundation:fdb_rs_test", false).await.unwrap();
    assert!(value.is_none());
}
