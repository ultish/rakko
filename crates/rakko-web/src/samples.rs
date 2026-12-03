//! Decoded sample values per topic, for filter autocomplete. Refreshed lazily (at most
//! once a minute per topic) from the newest few messages of each partition, so a
//! keystroke never touches Kafka.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rakko_core::error::AppResult;
use rakko_core::kafka::consumer::{partition_watermarks, read_seek_page, SeekPageRequest};
use rakko_core::query_complete::Root;
use rakko_core::serde_detect::decode_json_value;
use serde_json::Value;

use crate::runtime::{schema_ids, ProfileRuntime};

const TTL: Duration = Duration::from_secs(60);
const PER_PARTITION: usize = 25;
const MAX_PARTITIONS: usize = 16;
/// Extra windows per partition, spread evenly over its retained offsets, that are read
/// only to discover Avro schema ids (RecordNameStrategy topics mix several record types,
/// and a type absent from the newest messages would otherwise never be suggested).
const SPREAD_WINDOWS: usize = 6;
const SPREAD_WINDOW_SIZE: usize = 10;
/// Messages bigger than this aren't sampled: the sample only has to show the field
/// names, and decoding a huge payload per refresh isn't worth it.
const MAX_SAMPLE_BYTES: usize = 256 * 1024;

#[derive(Default)]
pub struct Samples {
    keys: Vec<Value>,
    values: Vec<Value>,
    /// Schema ids behind the topic's keys / values: those in recent and spread-out messages plus the latest
    /// `<topic>-key` / `<topic>-value` (TopicNameStrategy) subjects.
    pub key_schema_ids: Vec<u32>,
    pub value_schema_ids: Vec<u32>,
}

impl Samples {
    pub fn for_root(&self, root: Root) -> Vec<Value> {
        match root {
            Root::Key => self.keys.clone(),
            Root::Value => self.values.clone(),
        }
    }
}

type Slot = Arc<tokio::sync::Mutex<Option<(Instant, Arc<Samples>)>>>;

#[derive(Default)]
pub struct SampleCache {
    slots: Mutex<HashMap<(String, String), Slot>>,
}

impl SampleCache {
    pub async fn get(&self, rt: &Arc<ProfileRuntime>, topic: &str) -> AppResult<Arc<Samples>> {
        let slot = {
            let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
            slots.entry((rt.name.clone(), topic.to_string())).or_default().clone()
        };
        // Holding the slot for the refresh makes concurrent keystrokes wait for one load.
        let mut guard = slot.lock().await;
        if let Some((at, samples)) = guard.as_ref() {
            if at.elapsed() < TTL {
                return Ok(samples.clone());
            }
        }
        let samples = Arc::new(load(rt, topic).await?);
        *guard = Some((Instant::now(), samples.clone()));
        Ok(samples)
    }

    pub fn sweep(&self) {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        slots.retain(|_, slot| match slot.try_lock() {
            Ok(g) => g.as_ref().is_some_and(|(at, _)| at.elapsed() < TTL * 10),
            Err(_) => true,
        });
    }
}

async fn load(rt: &Arc<ProfileRuntime>, topic: &str) -> AppResult<Samples> {
    let marks = partition_watermarks(&rt.profile, topic).await?;
    let pages = futures::future::join_all(
        marks
            .iter()
            .filter(|m| m.message_count() > 0)
            .take(MAX_PARTITIONS)
            .map(|m| read_seek_page(&rt.profile, topic, m.partition, SeekPageRequest::Latest { page_size: PER_PARTITION })),
    )
    .await;

    let mut messages = Vec::new();
    // One unreadable partition shouldn't blank the suggestions for the rest.
    for (msgs, _) in pages.into_iter().flatten() {
        messages.extend(msgs);
    }
    messages.retain(|m| {
        m.key.as_ref().map_or(0, Vec::len) <= MAX_SAMPLE_BYTES && m.value.as_ref().map_or(0, Vec::len) <= MAX_SAMPLE_BYTES
    });
    let ids: Vec<u32> = messages.iter().flat_map(schema_ids).collect();
    rt.ensure_schemas(ids).await;
    let spread = spread_messages(rt, topic, &marks).await;
    // Schema-derived fields too: the latest TopicNameStrategy schemas (this also covers an
    // empty topic) on top of whatever ids the sampled messages carried.
    let (key_schema_ids, value_schema_ids) = topic_schema_ids(rt, topic, messages.iter().chain(&spread)).await;
    rt.ensure_schemas(key_schema_ids.iter().chain(&value_schema_ids).copied()).await;

    let rt = rt.clone();
    tokio::task::spawn_blocking(move || {
        rt.with_registry(|reg| {
            let mut out = Samples { key_schema_ids: key_schema_ids.clone(), value_schema_ids: value_schema_ids.clone(), ..Default::default() };
            if let Some(reg) = reg {
                let skeletons = |ids: &[u32]| -> Vec<Value> {
                    ids.iter().filter_map(|id| reg.cached_schema(*id)).map(|s| s.skeleton()).collect()
                };
                out.keys.extend(skeletons(&key_schema_ids));
                out.values.extend(skeletons(&value_schema_ids));
            }
            for m in &messages {
                if let Some(v) = m.key.as_deref().and_then(|b| decode_json_value(b, reg)) {
                    out.keys.push(v);
                }
                if let Some(v) = m.value.as_deref().and_then(|b| decode_json_value(b, reg)) {
                    out.values.push(v);
                }
            }
            out
        })
    })
    .await
    .map_err(|e| rakko_core::error::AppError::Other(format!("sample decode panicked: {e}")))
}

/// Skeleton of the latest version of `subject`, for completing against a schema the user
/// picked rather than against sampled messages. `None` when the subject doesn't exist.
pub async fn subject_skeleton(rt: &Arc<ProfileRuntime>, subject: &str) -> AppResult<Option<Value>> {
    let Some(base) = rt.profile.schema_registry_url.as_deref() else { return Ok(None) };
    use rakko_core::kafka::schema_admin::{get_version, list_subjects};
    if !list_subjects(base).await?.iter().any(|s| s == subject) {
        return Ok(None);
    }
    let version = get_version(base, subject, "latest").await?;
    let Ok(id) = u32::try_from(version.id) else { return Ok(None) };
    rt.ensure_schema(id).await;
    Ok(rt.with_registry(|reg| reg.and_then(|r| r.cached_schema(id)).map(|s| s.skeleton())))
}

/// Start offsets of `SPREAD_WINDOWS` windows of `size` messages spread evenly across
/// `[low, high)`, first at `low` and last ending at `high`. Fewer when the range is small.
fn spread_offsets(low: i64, high: i64, size: usize, windows: usize) -> Vec<i64> {
    let size = size as i64;
    let span = high - low;
    if span <= size || windows < 2 {
        return vec![low];
    }
    let last = high - size;
    let mut starts: Vec<i64> = (0..windows as i64).map(|i| low + (last - low) * i / (windows as i64 - 1)).collect();
    starts.dedup();
    starts
}

/// Messages from windows spread across every partition's history, for schema-id discovery only.
async fn spread_messages(
    rt: &Arc<ProfileRuntime>,
    topic: &str,
    marks: &[rakko_core::kafka::consumer::PartitionWatermarks],
) -> Vec<rakko_core::raw_message::RawMessage> {
    let reads = marks.iter().filter(|m| m.message_count() > 0).take(MAX_PARTITIONS).flat_map(|m| {
        spread_offsets(m.low, m.high, SPREAD_WINDOW_SIZE, SPREAD_WINDOWS).into_iter().map(move |from_offset| {
            read_seek_page(&rt.profile, topic, m.partition, SeekPageRequest::Forward { from_offset, page_size: SPREAD_WINDOW_SIZE })
        })
    });
    let mut out: Vec<_> = futures::future::join_all(reads).await.into_iter().flatten().flat_map(|(msgs, _)| msgs).collect();
    out.retain(|m| {
        m.key.as_ref().map_or(0, Vec::len) <= MAX_SAMPLE_BYTES && m.value.as_ref().map_or(0, Vec::len) <= MAX_SAMPLE_BYTES
    });
    out
}

/// Schema ids behind the key and value of this topic: those carried by the sampled
/// messages, plus the latest version of the `<topic>-key` / `<topic>-value` subjects.
async fn topic_schema_ids<'a>(
    rt: &Arc<ProfileRuntime>,
    topic: &str,
    messages: impl Iterator<Item = &'a rakko_core::raw_message::RawMessage>,
) -> (Vec<u32>, Vec<u32>) {
    use rakko_core::serde_detect::avro_schema_id;
    let (mut keys, mut values) = (Vec::new(), Vec::new());
    for m in messages {
        keys.extend(m.key.as_deref().and_then(avro_schema_id));
        values.extend(m.value.as_deref().and_then(avro_schema_id));
    }
    if let Some(base) = rt.profile.schema_registry_url.as_deref() {
        for (suffix, ids) in [("key", &mut keys), ("value", &mut values)] {
            // 404 just means this topic doesn't use that strategy/side.
            if let Ok(v) = rakko_core::kafka::schema_admin::get_version(base, &format!("{topic}-{suffix}"), "latest").await {
                if let Ok(id) = u32::try_from(v.id) {
                    ids.push(id);
                }
            }
        }
    }
    keys.sort_unstable();
    keys.dedup();
    values.sort_unstable();
    values.dedup();
    (keys, values)
}

#[cfg(test)]
mod tests {
    use super::spread_offsets;

    #[test]
    fn small_ranges_use_one_window_at_the_start() {
        assert_eq!(spread_offsets(5, 15, 10, 6), vec![5]);
    }

    #[test]
    fn large_ranges_span_first_to_last_window() {
        assert_eq!(spread_offsets(0, 1000, 10, 6), vec![0, 198, 396, 594, 792, 990]);
    }
}
