/*
 *
 *  * Copyright (c) 2025 Couchbase, Inc.
 *  *
 *  * Licensed under the Apache License, Version 2.0 (the "License");
 *  * you may not use this file except in compliance with the License.
 *  * You may obtain a copy of the License at
 *  *
 *  *    http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing, software
 *  * distributed under the License is distributed on an "AS IS" BASIS,
 *  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  * See the License for the specific language governing permissions and
 *  * limitations under the License.
 *
 */

use crate::httpx::decoder::{Decoder, Token};
use crate::httpx::error::Error;
use crate::httpx::error::Result as HttpxResult;
use futures::{stream, FutureExt, Stream, TryStreamExt};
use serde_json::Value;
use std::cmp::{PartialEq, PartialOrd};
use std::collections::HashMap;

#[derive(PartialEq, Eq, PartialOrd, Debug)]
enum RowStreamState {
    Start = 0,
    Rows = 1,
    PostRows = 2,
    End = 3,
}

pub struct RawJsonRowStreamer {
    stream: Decoder,
    rows_attrib: String,
    attribs: HashMap<String, Value>,
    state: RowStreamState,
}

pub enum RawJsonRowItem {
    Row(Vec<u8>),
    Metadata(Vec<u8>),
}

impl RawJsonRowStreamer {
    pub fn new(stream: Decoder, rows_attrib: impl Into<String>) -> Self {
        Self {
            stream,
            rows_attrib: rows_attrib.into(),
            attribs: HashMap::new(),
            state: RowStreamState::Start,
        }
    }

    async fn begin(&mut self) -> HttpxResult<()> {
        if self.state != RowStreamState::Start {
            return Err(Error::new_message_error(
                "unexpected parsing state during begin",
            ));
        }

        let first = self.stream.token().await?;

        if first != Token::Delim('{') {
            return Err(Error::new_message_error(
                "expected an opening brace for the result",
            ));
        }

        loop {
            if !self.stream.more().await {
                self.state = RowStreamState::End;
                self.stream.read_to_end().await;
                break;
            }

            let token = self.stream.token().await?;
            let key = match token {
                Token::String(s) => s,
                _ => {
                    return Err(Error::new_message_error(
                        "expected a string key for the result",
                    ));
                }
            };

            if key == self.rows_attrib.as_str() {
                let token = self.stream.token().await?;
                match token {
                    Token::Delim('[') => {
                        self.state = RowStreamState::Rows;
                    }
                    Token::Value(v) => {
                        if &v == b"null" {
                            continue;
                        }

                        return Err(Error::new_message_error(
                            "expected an opening bracket for the rows",
                        ));
                    }
                    _ => {
                        return Err(Error::new_message_error(
                            "expected an opening bracket for the rows",
                        ));
                    }
                }

                if self.stream.more().await {
                    self.state = RowStreamState::Rows;
                    break;
                }

                // There are no rows so we can just read the remaining metadata now.
                let token = match self.stream.token().await {
                    Ok(t) => t,
                    Err(e) => return Err(e),
                };

                match token {
                    Token::Delim(']') => {}
                    _ => {
                        return Err(Error::new_message_error(
                            "expected closing ] for the result",
                        ));
                    }
                }

                self.state = RowStreamState::PostRows;
                continue;
            }

            let value = self.stream.decode().await?;
            let value = serde_json::from_slice(&value)
                .map_err(|e| Error::new_message_error(format!("failed to parse value: {e}")))?;

            self.attribs.insert(key, value);
        }

        Ok(())
    }

    pub async fn has_more_rows(&mut self) -> bool {
        if self.state != RowStreamState::Rows {
            return false;
        }

        self.stream.more().await
    }

    pub async fn read_prelude(&mut self) -> HttpxResult<Vec<u8>> {
        self.begin().await?;
        serde_json::to_vec(&self.attribs)
            .map_err(|e| Error::new_message_error(format!("failed to read prelude: {e}")))
    }

    pub fn epilog(&mut self) -> HttpxResult<Vec<u8>> {
        serde_json::to_vec(&self.attribs)
            .map_err(|e| Error::new_message_error(format!("failed to read epilogue: {e}")))
    }

    pub async fn next(&mut self) -> Option<HttpxResult<RawJsonRowItem>> {
        if self.state == RowStreamState::End {
            return None;
        }

        loop {
            if self.state == RowStreamState::PostRows {
                let token = match self.stream.token().await {
                    Ok(t) => t,
                    Err(e) => return Some(Err(e)),
                };

                let key = match token {
                    Token::String(s) => s,
                    Token::Delim('}') => {
                        self.state = RowStreamState::End;
                        self.stream.read_to_end().await;

                        let metadata = match serde_json::to_vec(&self.attribs).map_err(|e| {
                            Error::new_message_error(format!("failed to encode metadata: {e}"))
                        }) {
                            Ok(m) => m,
                            Err(e) => return Some(Err(e)),
                        };

                        return Some(Ok(RawJsonRowItem::Metadata(metadata)));
                    }
                    _ => {
                        return Some(Err(Error::new_message_error(
                            "expected a string key for the result",
                        )));
                    }
                };

                let value = match self.stream.decode().await {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                };

                let value = match serde_json::from_slice::<Value>(&value) {
                    Ok(v) => v,
                    Err(e) => {
                        return Some(Err(Error::new_message_error(format!(
                            "failed to parse value: {e}"
                        ))))
                    }
                };

                self.attribs.insert(key, value);
                continue;
            }

            let row = match self.stream.decode().await {
                Ok(v) => v,
                Err(e) => return Some(Err(e)),
            };

            if !self.stream.more().await {
                let token = match self.stream.token().await {
                    Ok(t) => t,
                    Err(e) => return Some(Err(e)),
                };

                match token {
                    Token::Delim(']') => {}
                    _ => {
                        return Some(Err(Error::new_message_error(
                            "expected closing ] for the result",
                        )));
                    }
                }

                self.state = RowStreamState::PostRows;
            }

            return Some(Ok(RawJsonRowItem::Row(row)));
        }
    }

    pub fn into_stream(self) -> impl Stream<Item = HttpxResult<RawJsonRowItem>> {
        stream::unfold(self, |mut stream| async move {
            stream.next().await.map(|row| (row, stream))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll};

    /// Records when it is read to its end.
    struct Body {
        chunks: Vec<Bytes>,
        ended: Arc<AtomicBool>,
    }

    impl Stream for Body {
        type Item = HttpxResult<Bytes>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if self.chunks.is_empty() {
                self.ended.store(true, Ordering::SeqCst);
                Poll::Ready(None)
            } else {
                Poll::Ready(Some(Ok(self.chunks.remove(0))))
            }
        }
    }

    fn streamer(chunks: &[&'static [u8]]) -> (RawJsonRowStreamer, Arc<AtomicBool>) {
        let ended = Arc::new(AtomicBool::new(false));
        let body = Body {
            chunks: chunks.iter().map(|c| Bytes::from_static(c)).collect(),
            ended: ended.clone(),
        };
        (
            RawJsonRowStreamer::new(Decoder::new(body), "results"),
            ended,
        )
    }

    #[tokio::test]
    async fn reads_the_body_to_its_end_after_the_metadata() {
        let (mut s, ended) = streamer(&[b"{\"results\":[1,2],", b"\"status\":\"success\"}", b"\n"]);
        s.read_prelude().await.unwrap();
        assert!(matches!(s.next().await, Some(Ok(RawJsonRowItem::Row(_)))));
        assert!(matches!(s.next().await, Some(Ok(RawJsonRowItem::Row(_)))));
        assert!(!ended.load(Ordering::SeqCst));
        assert!(matches!(
            s.next().await,
            Some(Ok(RawJsonRowItem::Metadata(_)))
        ));
        assert!(ended.load(Ordering::SeqCst));
        assert!(s.next().await.is_none());
    }

    #[tokio::test]
    async fn reads_the_body_to_its_end_when_there_are_no_rows() {
        let (mut s, ended) = streamer(&[b"{\"status\":\"fatal\"}", b"\n"]);
        s.read_prelude().await.unwrap();
        assert!(ended.load(Ordering::SeqCst));
        assert!(!s.has_more_rows().await);
    }
}
