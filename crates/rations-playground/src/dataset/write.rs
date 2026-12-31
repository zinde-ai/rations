//! The shared writer of the dataset routes: hashes from any iterator, with bounded parallelism,
//! counting progress in a job that `GET /api/data/jobs/{id}` shows.

use std::collections::HashMap;
use std::mem;

use futures::stream::{FuturesUnordered, StreamExt};
use rations_server::pb;

use super::list::key_chunks;
use crate::data::{DataService, JobRef, SkippedRow};
use crate::lab::LabResult;

/// How many `HashSetMany` calls are in flight at once.
const PARALLEL_CALLS: usize = 4;
/// The most documents of one call.
const CHUNK_DOCUMENTS: usize = 1_000;
/// The most bytes of one call, unless a single document has more.
const CHUNK_BYTES: usize = 1024 * 1024;
/// The largest message the server reads, in MiB.
const MAX_MESSAGE_MIB: usize = 4;
/// The largest message the server reads.
const MAX_MESSAGE_BYTES: usize = MAX_MESSAGE_MIB * 1024 * 1024;

/// A hash to write.
pub(crate) struct Document {
    pub(crate) key: String,
    pub(crate) fields: Vec<pb::Field>,
    /// The line of the imported text it comes from.
    pub(crate) line: Option<usize>,
}

impl Document {
    /// How many bytes it takes in the message of a `HashSetMany`.
    fn message_bytes(&self) -> usize {
        let fields = self.fields.iter().map(|field| {
            let parts = scalar_bytes(field.name.len()) + scalar_bytes(field.value.len());
            delimited_bytes(parts)
        });
        delimited_bytes(scalar_bytes(self.key.len()) + fields.sum::<usize>())
    }
}

/// The bytes of a text of `len` bytes in a protobuf message, which leaves out an empty one.
fn scalar_bytes(len: usize) -> usize {
    if len == 0 {
        0
    } else {
        delimited_bytes(len)
    }
}

/// `len` bytes with the tag (one byte) and the length (7 bits in each byte) before them.
fn delimited_bytes(len: usize) -> usize {
    let bits = (usize::BITS - len.leading_zeros()).max(1) as usize;
    1 + bits.div_ceil(7) + len
}

/// The documents of one call, each key once.
#[derive(Default)]
struct Chunk {
    entries: Vec<pb::HashEntry>,
    /// The line of each key.
    lines: HashMap<String, Option<usize>>,
    bytes: usize,
}

impl Chunk {
    fn has_room_for(&self, document: &Document, bytes: usize) -> bool {
        self.entries.is_empty()
            || (self.entries.len() < CHUNK_DOCUMENTS
                && self.bytes + bytes <= CHUNK_BYTES
                && !self.lines.contains_key(&document.key))
    }

    fn add(&mut self, document: Document, bytes: usize) {
        let Document { key, fields, line } = document;
        self.lines.insert(key.clone(), line);
        self.entries.push(pb::HashEntry { key, fields });
        self.bytes += bytes;
    }
}

/// Splits documents into chunks, in their order. A repeated key starts a new chunk, so the key of
/// a refused entry names one document.
struct Chunks<I> {
    documents: I,
    next: Chunk,
}

impl<I: Iterator<Item = Document>> Iterator for Chunks<I> {
    type Item = Chunk;

    fn next(&mut self) -> Option<Chunk> {
        for document in self.documents.by_ref() {
            let bytes = document.message_bytes();
            let full = !self.next.has_room_for(&document, bytes);
            let chunk = full.then(|| mem::take(&mut self.next));
            self.next.add(document, bytes);
            if chunk.is_some() {
                return chunk;
            }
        }
        let last = mem::take(&mut self.next);
        (!last.entries.is_empty()).then_some(last)
    }
}

/// Counts a document that is not written, and lists it if it has a line and the job lists such
/// rows.
fn reject(job: &JobRef, key: String, line: Option<usize>, reason: String) {
    let view = &mut job.lock().view;
    view.rejected += 1;
    view.first_rejection
        .get_or_insert_with(|| format!("{key}: {reason}"));
    if let (Some(line), Some(skipped)) = (line, &mut view.skipped) {
        skipped.add(SkippedRow {
            line,
            key: Some(key),
            reason,
        });
    }
}

/// Writes `documents` with `HashSetMany`, many in each call. The iterator is read as the calls go
/// out, so a big run never holds all of its documents. Of a repeated key the last document wins.
///
/// A document the server refuses counts as `rejected`, the first one with its reason, and the rest
/// is still written; one with a `line` is also listed as skipped if the job lists such rows. So
/// does a document that is larger than a message may be, which is not sent. A call that fails as a
/// whole ends the run.
pub(crate) async fn write_hashes(
    service: &DataService,
    job: &JobRef,
    documents: impl IntoIterator<Item = Document>,
) -> LabResult<()> {
    let sendable = documents.into_iter().filter_map(|document| {
        if document.message_bytes() <= MAX_MESSAGE_BYTES {
            return Some(document);
        }
        let reason = format!("larger than the limit of {MAX_MESSAGE_MIB} MiB for one message");
        reject(job, document.key, document.line, reason);
        None
    });
    let mut chunks = Chunks {
        documents: sendable,
        next: Chunk::default(),
    };
    let mut calls = FuturesUnordered::new();
    // The keys of the calls in flight with their lines, by the number of the call.
    let mut in_flight: HashMap<usize, HashMap<String, Option<usize>>> = HashMap::new();
    let mut number = 0;
    let mut waiting = chunks.next();
    loop {
        // Calls may overtake each other, so a chunk waits for an earlier one with the same key.
        let ready = waiting.take_if(|chunk| {
            let sent = |key| in_flight.values().any(|lines| lines.contains_key(key));
            in_flight.len() < PARALLEL_CALLS && !chunk.lines.keys().any(sent)
        });
        if let Some(Chunk { entries, lines, .. }) = ready {
            number += 1;
            in_flight.insert(number, lines);
            let mut client = service.rations();
            calls.push(async move {
                let request = pb::HashSetManyRequest { entries };
                (number, client.hash_set_many(request).await)
            });
            waiting = chunks.next();
            continue;
        }
        let Some((number, reply)) = calls.next().await else {
            return Ok(());
        };
        let reply = reply?.into_inner();
        let lines = in_flight.remove(&number).unwrap_or_default();
        for refused in reply.rejected {
            let line = lines.get(&refused.key).copied().flatten();
            reject(job, refused.key, line, refused.message);
        }
        let mut job = job.lock();
        job.view.done += reply.written;
        job.refresh();
    }
}

/// Deletes `keys`, counting each as done; one that is already gone counts too.
pub(crate) async fn delete_keys(
    service: &DataService,
    job: &JobRef,
    keys: &[String],
) -> LabResult<()> {
    let mut client = service.rations();
    for chunk in key_chunks(keys) {
        let request = pb::KeysRequest {
            keys: chunk.to_vec(),
        };
        client.delete_keys(request).await?;
        let mut job = job.lock();
        job.view.done += chunk.len() as u64;
        job.refresh();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rations::db::{Config, Database};
    use rations_server::{serve, Node};
    use tokio::net::TcpListener;

    use super::*;
    use crate::data::DataError;
    use crate::playground::system_clock;

    /// A service on a new server.
    async fn service() -> DataService {
        let node = Arc::new(Node::new(Database::new(Config::default()), "write"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(serve(node, listener, std::future::pending()));
        DataService::new(&addr, system_clock()).unwrap()
    }

    fn with_value(key: &str, value: Vec<u8>) -> Document {
        let name = "f".to_owned();
        Document {
            key: key.to_owned(),
            fields: vec![pb::Field { name, value }],
            line: None,
        }
    }

    fn chunks(documents: Vec<Document>) -> Vec<Chunk> {
        Chunks {
            documents: documents.into_iter(),
            next: Chunk::default(),
        }
        .collect()
    }

    fn document(n: u64, fields: usize) -> Document {
        let fields = (0..fields)
            .map(|i| pb::Field {
                name: format!("f{i}"),
                value: b"x".to_vec(),
            })
            .collect();
        Document {
            key: format!("w:{n}"),
            fields,
            line: None,
        }
    }

    #[tokio::test]
    async fn a_refused_document_is_counted_and_the_rest_is_written() {
        let service = service().await;

        // The server refuses a hash without fields.
        let job = service.new_job("seed", 50);
        let documents = (0..50).map(|n| document(n, usize::from(n != 7)));
        write_hashes(&service, &job, documents).await.unwrap();
        {
            let job = job.lock();
            assert_eq!((job.view.done, job.view.rejected), (49, 1));
            let first = job.view.first_rejection.clone().unwrap();
            assert!(first.starts_with("w:7: "), "{first}");
        }

        let job = service.new_job("churn", 50);
        let keys: Vec<String> = (0..50).map(|n| format!("w:{n}")).collect();
        delete_keys(&service, &job, &keys).await.unwrap();
        assert_eq!(job.lock().view.done, 50);
        let left = service
            .rations()
            .list_keys(pb::ListKeysRequest {
                pattern: "*".into(),
            })
            .await
            .unwrap();
        assert!(left.into_inner().keys.is_empty());
    }

    #[test]
    fn chunks_are_bounded_in_documents_and_bytes() {
        let keys = |chunks: &[Chunk]| -> Vec<String> {
            let entries = chunks.iter().flat_map(|chunk| &chunk.entries);
            entries.map(|entry| entry.key.clone()).collect()
        };
        // Small documents: the count is the bound.
        let count = 2 * CHUNK_DOCUMENTS + 1;
        let small = chunks((0..count as u64).map(|n| document(n, 1)).collect());
        let sizes: Vec<usize> = small.iter().map(|chunk| chunk.entries.len()).collect();
        assert_eq!(sizes, [CHUNK_DOCUMENTS, CHUNK_DOCUMENTS, 1]);
        let want: Vec<String> = (0..count).map(|n| format!("w:{n}")).collect();
        assert_eq!(keys(&small), want);

        // Big documents of many sizes: the bytes are, and one over the bound goes alone.
        let sizes = (0..60).map(|n| if n == 30 { 2 * CHUNK_BYTES } else { n * 7_000 });
        let documents: Vec<Document> = sizes
            .enumerate()
            .map(|(n, size)| with_value(&format!("w:{n}"), vec![b'x'; size]))
            .collect();
        let big = chunks(documents);
        assert_eq!(keys(&big), want[..60]);
        assert!(big.len() > 10);
        for chunk in &big {
            assert!(chunk.bytes <= CHUNK_BYTES || chunk.entries.len() == 1);
        }
        assert!(big.iter().any(|chunk| chunk.bytes > CHUNK_BYTES));

        // A repeated key starts a new chunk.
        let repeated = chunks([0, 1, 0, 2].map(|n| document(n, 1)).into());
        let sizes: Vec<usize> = repeated.iter().map(|chunk| chunk.entries.len()).collect();
        assert_eq!(sizes, [2, 2]);
        assert_eq!(keys(&repeated), ["w:0", "w:1", "w:0", "w:2"]);
        assert!(chunks(Vec::new()).is_empty());
    }

    /// The size is exact: the server takes a document of the limit, and one more byte is refused
    /// without a call.
    #[tokio::test]
    async fn a_document_may_fill_a_message() {
        let service = service().await;
        let around = with_value("w:0", vec![b'x'; MAX_MESSAGE_BYTES - 100]).message_bytes();
        let fits = MAX_MESSAGE_BYTES - 100 + (MAX_MESSAGE_BYTES - around);
        for (len, want) in [(fits, (1, 0)), (fits + 1, (0, 1))] {
            let job = service.new_job("seed", 1);
            let documents = [with_value("w:0", vec![b'x'; len])];
            write_hashes(&service, &job, documents).await.unwrap();
            let job = job.lock();
            assert_eq!((job.view.done, job.view.rejected), want);
            if want.1 == 1 {
                let first = job.view.first_rejection.clone().unwrap();
                assert!(first.contains("4 MiB"), "{first}");
            }
        }
        // Without a call: no server is there to refuse it.
        let nowhere = DataService::new("http://127.0.0.1:1", system_clock()).unwrap();
        let job = nowhere.new_job("seed", 1);
        let documents = [with_value("w:0", vec![b'x'; fits + 1])];
        write_hashes(&nowhere, &job, documents).await.unwrap();
        assert_eq!(job.lock().view.rejected, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_last_document_of_a_repeated_key_wins() {
        let service = service().await;
        for round in 0..5 {
            // A full chunk that ends with the key, then a small one with the key alone, which
            // would overtake the first if it did not wait.
            let key = format!("r:{round}");
            let mut documents: Vec<Document> = (1..CHUNK_DOCUMENTS as u64)
                .map(|n| document(n, 20))
                .collect();
            documents.push(with_value(&key, b"first".to_vec()));
            documents.push(with_value(&key, b"last".to_vec()));
            let job = service.new_job("seed", documents.len() as u64);
            write_hashes(&service, &job, documents).await.unwrap();
            assert_eq!(job.lock().view.done, CHUNK_DOCUMENTS as u64 + 1);
            let field = "f".to_owned();
            let request = pb::HashGetRequest { key, field };
            let stored = service.rations().hash_get(request).await.unwrap();
            assert_eq!(stored.into_inner().value, b"last", "round {round}");
        }
    }

    #[tokio::test]
    async fn an_unreachable_server_ends_the_run() {
        let service = DataService::new("http://127.0.0.1:1", system_clock()).unwrap();
        let job = service.new_job("seed", 1);
        let result = write_hashes(&service, &job, [document(0, 1)]).await;
        assert!(matches!(result, Err(DataError::Rpc(_))), "{result:?}");
        assert_eq!(job.lock().view.rejected, 0);
    }
}
