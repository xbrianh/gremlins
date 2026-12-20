use serde_json::json;
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub struct ScriptedPeer {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl ScriptedPeer {
    pub fn join(mut self) -> thread::Result<()> {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.take().unwrap().join()
    }
}

impl Drop for ScriptedPeer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Serve repeated Responses requests, or empty completions when no reply is supplied.
pub fn scripted_peer(reply: Option<&str>) -> (String, ScriptedPeer) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let body = completion(reply);
    let stop = Arc::new(AtomicBool::new(false));
    let peer_stop = stop.clone();
    let thread = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut requested = false;
        while !peer_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => {
                    respond(stream, &body);
                    requested = true;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        requested || Instant::now() < deadline,
                        "agent never requested a completion"
                    );
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("accept: {error}"),
            }
        }
        assert!(requested, "agent never requested a completion");
    });
    (
        format!("http://{address}/v1"),
        ScriptedPeer {
            stop,
            thread: Some(thread),
        },
    )
}

fn completion(reply: Option<&str>) -> String {
    let output = match reply {
        Some(text) => json!([{
            "id": "scripted-message", "type": "message", "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}]
        }]),
        None => json!([]),
    };
    let output_tokens = usize::from(reply.is_some());
    let event = json!({
        "type": "response.completed",
        "response": {
            "id": "scripted", "object": "response", "status": "completed",
            "model": "scripted", "output": output,
            "usage": {"input_tokens": 1, "output_tokens": output_tokens,
                "total_tokens": 1 + output_tokens}
        }
    });
    format!("event: response.completed\ndata: {event}\n\ndata: [DONE]\n\n")
}

fn respond(mut stream: TcpStream, body: &str) {
    // Accepted sockets inherit the listener's non-blocking mode on some platforms.
    stream.set_nonblocking(false).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut request = Vec::new();
    let mut byte = [0];
    while !request.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).unwrap();
        request.push(byte[0]);
    }
    let headers = String::from_utf8(request).unwrap();
    let length: usize = headers
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse().unwrap())
        })
        .expect("completion request content length");
    let mut request_body = vec![0; length];
    stream.read_exact(&mut request_body).unwrap();
    write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
}
