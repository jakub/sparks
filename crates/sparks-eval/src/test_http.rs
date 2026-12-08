use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// Returning None closes the connection before sending any response bytes.
pub async fn serve(
    count: usize,
    reply: impl Fn(usize, Value) -> Option<Value> + Send + 'static,
) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for i in 0..count {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(&mut socket);
            let mut size = None;
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.eq_ignore_ascii_case("content-length")
                {
                    size = Some(v.trim().parse::<usize>().unwrap());
                }
            }
            let mut bytes = vec![0; size.unwrap()];
            reader.read_exact(&mut bytes).await.unwrap();
            if let Some(response) = reply(i, serde_json::from_slice(&bytes).unwrap()) {
                let body = response.to_string();
                let wire = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(wire.as_bytes()).await.unwrap();
            }
        }
    });
    (format!("http://{address}"), server)
}
