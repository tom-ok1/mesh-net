use std::num::NonZeroU64;
use std::time::Duration;

use messaging_link::{LaneSender, LinkError, LinkReceiver, RawTransport};
use messaging_link_memory::{Air, Shape};

#[tokio::test(flavor = "current_thread")]
async fn a_radio_channel_carries_a_message_and_no_channel_opens_out_of_range()
-> Result<(), LinkError> {
    let air = Air::new();
    let (a, _) = air.radio(0);
    let (b, _) = air.radio(1);
    let (mut to_b, _) = a.connect(&1).await?;
    let (_, mut from_a) = b.accept().await?;
    to_b.send(b"hello".to_vec()).await?;
    assert_eq!(from_a.recv().await?, b"hello".to_vec());

    air.set_range(0, 1, false);
    assert!(a.connect(&1).await.is_err());
    Ok(())
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_shaped_channel_delivers_after_the_transmission_time_at_its_rate_plus_its_delay()
-> Result<(), LinkError> {
    let air = Air::with_seed(7);
    let (a, _) = air.radio(0);
    let (b, _) = air.radio(1);
    air.set_shape(
        0,
        1,
        Shape {
            delay: Duration::from_millis(250),
            rate_bps: NonZeroU64::new(9_600),
            ..Shape::default()
        },
    );
    let (mut to_b, _) = a.connect(&1).await?;
    let (_, mut from_a) = b.accept().await?;
    to_b.send(vec![0; 1_200]).await?;
    assert_eq!(from_a.recv().await?.len(), 1_200);
    assert_eq!(air.elapsed(), Duration::from_millis(1_250));
    Ok(())
}

#[test]
fn a_shape_set_for_one_direction_leaves_the_other_direction_default() {
    let air = Air::new();
    let late = Shape {
        delay: Duration::from_secs(1),
        ..Shape::default()
    };
    air.set_shape(0, 1, late);
    assert_eq!(air.shape(0, 1), late);
    assert_eq!(air.shape(1, 0), Shape::default());
}
