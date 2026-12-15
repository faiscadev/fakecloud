//! A fake container engine shared by the runtime and lifecycle tests: a
//! shell-script CLI that logs every call, and a tiny HTTP server standing in
//! for every container's `GET /ping`. No daemon is needed.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use fakecloud_core::container_net::HostNetworking;

use super::containers::{EndpointRuntime, ModelArtifacts};

pub(crate) struct Fake {
    pub(crate) dir: PathBuf,
    pub(crate) healthy: Arc<AtomicBool>,
    pub(crate) rt: EndpointRuntime,
}

impl Fake {
    pub(crate) async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let healthy = Arc::new(AtomicBool::new(true));
        let flag = healthy.clone();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((mut sock, _)) = listener.accept().await {
                let flag = flag.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = sock.read(&mut buf).await;
                    let code = if flag.load(Ordering::SeqCst) {
                        "200 OK"
                    } else {
                        "503 Service Unavailable"
                    };
                    let resp = format!(
                        "HTTP/1.1 {code}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        let dir = std::env::temp_dir().join(format!(
            "fakecloud-sagemaker-fake-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let d = dir.display();
        // `create` mints cid1, cid2, ...; `start` fails while `fail-start`
        // exists or for a container listed in `fail-start-ids`; `create` takes a second
        // while `slow-create` exists; `inspect` reports `exited` for a container listed in `dead`,
        // "No such container" for one listed in `gone`; `cp` fails while
        // `fail-cp` exists; `ps` prints `ps-out`.
        let script = format!(
            r#"#!/bin/sh
echo "$*" >> "{d}/log"
case "$1" in
  create) if [ -f "{d}/slow-create" ]; then sleep 1; fi; n=$(($(cat "{d}/n" 2>/dev/null || echo 0) + 1)); echo "$n" > "{d}/n"; echo "cid$n" ;;
  start) if [ -f "{d}/fail-start" ] || grep -qx "$2" "{d}/fail-start-ids" 2>/dev/null; then echo "boom" >&2; exit 1; fi ;;
  cp) if [ -f "{d}/fail-cp" ]; then echo "no space" >&2; exit 1; fi ;;
  port) echo "0.0.0.0:{port}" ;;
  inspect)
    id="$4"
    if grep -qx "$id" "{d}/gone" 2>/dev/null; then echo "Error: No such container: $id" >&2; exit 1; fi
    if grep -qx "$id" "{d}/dead" 2>/dev/null; then echo exited; else echo running; fi ;;
  ps) cat "{d}/ps-out" 2>/dev/null ;;
  logs) echo "fake container log" ;;
esac
exit 0
"#
        );
        let cli = dir.join("cli");
        std::fs::write(&cli, script).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let net = HostNetworking {
            host_alias: "host.docker.internal".into(),
            add_host_arg: None,
            sibling_host: "127.0.0.1".into(),
        };
        let rt = EndpointRuntime::with_cli(cli.display().to_string(), net, 4566).unwrap();
        Self { dir, healthy, rt }
    }

    pub(crate) fn log(&self) -> Vec<String> {
        std::fs::read_to_string(self.dir.join("log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    /// The logged calls whose first word is `verb`.
    pub(crate) fn calls(&self, verb: &str) -> Vec<String> {
        self.log()
            .into_iter()
            .filter(|l| l.split_whitespace().next() == Some(verb))
            .collect()
    }

    pub(crate) fn flag(&self, name: &str, contents: &str) {
        std::fs::write(self.dir.join(name), contents).unwrap();
    }
}

impl Drop for Fake {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[derive(Default)]
pub(crate) struct Artifacts(pub(crate) HashMap<String, Vec<u8>>);

impl ModelArtifacts for Artifacts {
    fn fetch(&self, _account: &str, s3_uri: &str) -> Result<Vec<u8>, String> {
        self.0
            .get(s3_uri)
            .cloned()
            .ok_or_else(|| "NoSuchKey".to_string())
    }
}
