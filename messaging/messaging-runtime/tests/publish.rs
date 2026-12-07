//! Publishing and subscribing between runtimes over the in-memory net, with tokio's
//! clock paused.

mod members;
pub mod mesh;
pub mod net;

use messaging_wire::{MAX_FRAME_LEN, MAX_SUBSCRIPTIONS};
use model::{RequestError, Topic};
use model_testkit::running::{Delivery, Source};

use crate::mesh::{Mesh, mesh, pattern, published};
use crate::net::{TestResult, WAIT_MS};

#[tokio::test(start_paused = true)]
async fn a_publish_that_arrived_before_an_unsubscribe_is_not_returned_after_it() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let three = Topic::new(b"three".to_vec()).unwrap();
    let four = Topic::new(b"four".to_vec()).unwrap();
    assert!(
        running
            .advance_until(0, 3_000, |s| s.reachable.contains(&ids[1]))
            .await?
    );
    running.nodes[1]
        .subscribe(pattern("thr**").unwrap())
        .unwrap();
    running.nodes[1]
        .subscribe(pattern("fo**").unwrap())
        .unwrap();
    running.advance(1_000).await?;
    running.nodes[0]
        .publish(three.clone(), b"unsubscribed".to_vec())
        .unwrap();
    running.nodes[0]
        .publish(four.clone(), b"still held".to_vec())
        .unwrap();
    running.nodes[0]
        .notify(ids[1], None, b"sent".to_vec())
        .unwrap();
    running.advance_only(0, 200).await?;
    running.nodes[1].unsubscribe(&pattern("thr**").unwrap());
    let got = [
        running.delivery(1, WAIT_MS).await?,
        running.delivery(1, WAIT_MS).await?,
    ];
    let still_held = Some(Delivery {
        from: published(ids[0], &four),
        payload: b"still held".to_vec(),
    });
    let notified = Some(Delivery {
        from: Source::Notified { claimed: ids[0] },
        payload: b"sent".to_vec(),
    });
    assert!(
        got.contains(&still_held) && got.contains(&notified),
        "a publish that arrived before the unsubscribe was returned after it: {got:?}"
    );
    running.nodes[1]
        .subscribe(pattern("thr**").unwrap())
        .unwrap();
    running.advance(1_000).await?;
    running.nodes[0]
        .publish(three.clone(), b"again".to_vec())
        .unwrap();
    let third = running
        .delivery(1, WAIT_MS)
        .await?
        .ok_or("nothing was delivered")?;
    assert_eq!(
        (third.from, third.payload),
        (published(ids[0], &three), b"again".to_vec())
    );
    assert_eq!(
        running.nodes[0].publish(three, vec![0; MAX_FRAME_LEN]),
        Err(RequestError::PayloadTooLarge)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_65th_pattern_is_refused() -> TestResult {
    let Mesh { mut running, .. } = mesh(1, &[]).unwrap();
    for i in 0..MAX_SUBSCRIPTIONS {
        running.nodes[0]
            .subscribe(pattern(&format!("p{i}")).unwrap())
            .unwrap();
    }
    assert_eq!(
        running.nodes[0].subscribe(pattern("one-more").unwrap()),
        Err(RequestError::TooManySubscriptions)
    );
    running.nodes[0].subscribe(pattern("p0").unwrap()).unwrap();
    running.nodes[0].unsubscribe(&pattern("p0").unwrap());
    running.nodes[0]
        .subscribe(pattern("one-more").unwrap())
        .unwrap();
    assert_eq!(running.nodes[0].status().subscriptions, MAX_SUBSCRIPTIONS);
    Ok(())
}
