use super::*;
use crate::lifecycle::tests::{host_on_socket, Boot, Harness};

#[tokio::test(start_paused = true)]
async fn a_turn_claimed_as_the_host_goes_offline_for_eighteen_minutes_claims_again_and_runs_once_it_returns() {
    tokio::time::timeout(Duration::from_hours(24), async {
        let mut lifecycle = host_on_socket("run-scenario-offline", 1, Harness::Echo, Boot::Works);
        let mut host = host("scenario-offline");
        lifecycle.send(off_turn(&lifecycle, "turn-1", "session-1"));
        let store = lifecycle.store.clone();
        let (listener, url) = listening().await;
        let claim = served(&mut host, &mut lifecycle, &url, async {
            let mut peer = Peer::welcome(&listener, store, None).await;
            let claim = loop {
                let message = peer
                    .socket
                    .next()
                    .await
                    .expect("the host stays connected")
                    .expect("a frame");
                let wire: serde_json::Value =
                    serde_json::from_str(message.to_text().expect("a text frame")).expect("a JSON frame");
                if wire["message"]["type"] == "TurnClaim" {
                    break wire;
                }
            };
            peer.hang_up().await;
            claim
        })
        .await;

        tokio::time::sleep(Duration::from_mins(18)).await;

        let store = lifecycle.store.clone();
        let (listener, url) = listening().await;
        let read = served(&mut host, &mut lifecycle, &url, async {
            let mut peer = Peer::welcome(&listener, store, None).await;
            let read = peer.until("TurnComplete").await;
            peer.hang_up().await;
            read
        })
        .await;
        assert_eq!(
            kinds(&read),
            ["TurnClaim", "TurnRepositoryReady", "TurnLines", "TurnComplete"]
        );
        assert_eq!(
            read[0]["seq"], claim["seq"],
            "the TurnClaim is the one sent before the host went offline"
        );
        assert_eq!(read[0]["message"]["turnId"], "turn-1");
        assert_eq!(
            lifecycle.log().iter().filter(|line| line.starts_with("boot ")).count(),
            1
        );
    })
    .await
    .expect("the scenario ends within its bound");
}
