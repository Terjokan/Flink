//! Only one Flink per account folder: a second start brings the first one to the front. The
//! running program listens on a port of this computer and writes port and password to a file
//! that only this user can read.
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::time::Duration;

use data_encoding::HEXLOWER;

use crate::desktop_watch::write_private;

const FILE: &str = "running";
const PATIENCE: Duration = Duration::from_secs(2);
const YES: &str = "flink";

/// Asks a running Flink to show its window. False: none is running.
fn wake_other(data: &Path) -> bool {
    let Ok(text) = std::fs::read_to_string(data.join(FILE)) else {
        return false;
    };
    let Some((port, word)) = text.split_once(' ') else {
        return false;
    };
    let Ok(port) = port.parse::<u16>() else {
        return false;
    };
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let Ok(mut s) = TcpStream::connect_timeout(&address, PATIENCE) else {
        return false;
    };
    let _ = s.set_read_timeout(Some(PATIENCE));
    let mut answer = String::new();
    writeln!(s, "{word}").is_ok()
        && s.take(16).read_to_string(&mut answer).is_ok()
        && answer.trim() == YES
}

/// True when this is the only Flink here; `shown` runs whenever another start asks for the
/// window. False: the other one was asked, and this program should end.
pub fn claim(data: &Path, shown: impl Fn() + Send + 'static) -> bool {
    if wake_other(data) {
        return false;
    }
    let started = || -> std::io::Result<()> {
        std::fs::create_dir_all(data)?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let word: [u8; 16] = flink_crypto::random_array().map_err(std::io::Error::other)?;
        let word = HEXLOWER.encode(&word);
        let text = format!("{} {word}", listener.local_addr()?.port());
        write_private(&data.join(FILE), text.as_bytes())?;
        std::thread::Builder::new()
            .name("flink-instance".into())
            .spawn(move || {
                for stream in listener.incoming().flatten() {
                    let _ = stream.set_read_timeout(Some(PATIENCE));
                    let mut line = String::new();
                    let read = BufReader::new((&stream).take(64)).read_line(&mut line);
                    if read.is_ok() && line.trim() == word {
                        let _ = writeln!(&stream, "{YES}");
                        shown();
                    }
                }
            })?;
        Ok(())
    };
    if let Err(e) = started() {
        tracing::warn!(event = "instance.not_claimed", error = %e);
    }
    true
}

/// Before the updated program starts: it must not take this one for running.
pub fn release(data: &Path) {
    let _ = std::fs::remove_file(data.join(FILE));
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn second_start_wakes_the_first() {
        let dir = std::env::temp_dir().join(format!("flink-instance-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (tell, told) = std::sync::mpsc::channel();
        assert!(claim(&dir, move || tell.send(()).unwrap()));
        assert!(!claim(&dir, || {}));
        told.recv_timeout(PATIENCE).unwrap();
        // A stale file of a program that is gone, or a wrong word, does not count.
        let text = std::fs::read_to_string(dir.join(FILE)).unwrap();
        let port = text.split_once(' ').unwrap().0;
        std::fs::write(dir.join(FILE), format!("{port} 00")).unwrap();
        assert!(!wake_other(&dir));
        release(&dir);
        assert!(claim(&dir, || {}));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
