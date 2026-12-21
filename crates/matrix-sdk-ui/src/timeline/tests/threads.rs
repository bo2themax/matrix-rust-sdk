// Copyright 2026 The Matrix.org Foundation C.I.C.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A thread's latest reply that no cache has is fetched after its thread root
//! is shown, not before (TADIXS fork).

use matrix_sdk::deserialized_responses::{ThreadSummary as SdkThreadSummary, TimelineEvent};
use matrix_sdk_test::{User, async_test};
use ruma::{EventId, event_id};

use super::{TestRoomDataProvider, TestTimeline, TestTimelineBuilder};
use crate::timeline::TimelineDetails;

fn reply(timeline: &TestTimeline, id: &EventId, body: &str) -> TimelineEvent {
    timeline.factory.text_msg(body).sender(User::Bob).event_id(id).into_event()
}

/// The latest reply of `root`'s thread, and how many replies it has.
async fn summary(timeline: &TestTimeline, root: &EventId) -> (Option<String>, u32) {
    let items = timeline.controller.items().await;
    let item = items
        .iter()
        .filter_map(|item| item.as_event())
        .find(|item| item.event_id() == Some(root))
        .expect("the thread root is shown");
    let summary = item.content().thread_summary().expect("the thread root has a summary");
    let latest = match summary.latest_event {
        TimelineDetails::Ready(event) => {
            Some(event.content.as_message().unwrap().body().to_owned())
        }
        TimelineDetails::Unavailable => None,
        other => panic!("unexpected latest reply: {other:?}"),
    };
    (latest, summary.num_replies)
}

async fn timeline_with_server_events(
    events: impl FnOnce(&TestTimeline) -> Vec<TimelineEvent>,
) -> (TestTimeline, tokio::sync::mpsc::UnboundedReceiver<(ruma::OwnedEventId, ruma::OwnedEventId)>)
{
    // The factory is needed to make the events the provider is made with.
    let scratch = TestTimeline::new().await;
    let provider = events(&scratch)
        .into_iter()
        .fold(TestRoomDataProvider::default(), |provider, event| provider.with_server_event(event));
    let timeline = TestTimelineBuilder::new().provider(provider).build().await;
    let (requests, queue) = tokio::sync::mpsc::unbounded_channel();
    timeline.controller.ask_for_thread_replies_through(requests).await;
    (timeline, queue)
}

#[async_test]
async fn test_missing_latest_reply_is_asked_for_then_filled_in() {
    let root = event_id!("$root");
    let latest = event_id!("$latest");
    let (timeline, mut queue) =
        timeline_with_server_events(|t| vec![reply(t, latest, "the last one")]).await;

    let summary_reply =
        timeline.factory.text_msg("the last one").sender(User::Bob).event_id(latest);
    timeline
        .handle_live_event(
            timeline
                .factory
                .text_msg("root")
                .sender(User::Alice)
                .event_id(root)
                .with_bundled_thread_summary(
                    summary_reply.into_raw_sync().cast_unchecked(),
                    3,
                    false,
                ),
        )
        .await;

    // Shown at once, without the reply, which is asked for once.
    assert_eq!(summary(&timeline, root).await, (None, 3));
    assert_eq!(queue.try_recv().unwrap(), (root.to_owned(), latest.to_owned()));
    assert!(queue.try_recv().is_err());

    // Filled in once fetched.
    let fetched = reply(&timeline, latest, "the last one");
    timeline.controller.fill_thread_latest_reply(root.to_owned(), latest.to_owned(), fetched).await;
    assert_eq!(summary(&timeline, root).await, (Some("the last one".to_owned()), 3));
}

#[async_test]
async fn test_reply_fetched_after_a_newer_one_is_left_out() {
    let root = event_id!("$root");
    let older = event_id!("$older");
    let newer = event_id!("$newer");
    let (timeline, mut queue) = timeline_with_server_events(|_| vec![]).await;

    let summary_reply = timeline.factory.text_msg("older").sender(User::Bob).event_id(older);
    timeline
        .handle_live_event(
            timeline
                .factory
                .text_msg("root")
                .sender(User::Alice)
                .event_id(root)
                .with_bundled_thread_summary(
                    summary_reply.into_raw_sync().cast_unchecked(),
                    1,
                    false,
                ),
        )
        .await;
    assert_eq!(queue.try_recv().unwrap(), (root.to_owned(), older.to_owned()));

    // A newer reply before the older one is here.
    timeline
        .controller
        .handle_thread_summary(
            root.to_owned(),
            SdkThreadSummary { latest_reply: Some(newer.to_owned()), num_replies: 2 },
        )
        .await;
    assert_eq!(queue.try_recv().unwrap(), (root.to_owned(), newer.to_owned()));

    let fetched_older = reply(&timeline, older, "older");
    timeline
        .controller
        .fill_thread_latest_reply(root.to_owned(), older.to_owned(), fetched_older)
        .await;
    assert_eq!(summary(&timeline, root).await, (None, 2));

    let fetched_newer = reply(&timeline, newer, "newer");
    timeline
        .controller
        .fill_thread_latest_reply(root.to_owned(), newer.to_owned(), fetched_newer)
        .await;
    assert_eq!(summary(&timeline, root).await, (Some("newer".to_owned()), 2));

    // A late copy of the same reply changes nothing.
    let again = reply(&timeline, older, "older");
    timeline.controller.fill_thread_latest_reply(root.to_owned(), older.to_owned(), again).await;
    assert_eq!(summary(&timeline, root).await, (Some("newer".to_owned()), 2));
}
