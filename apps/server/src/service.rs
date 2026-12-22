//! Installs the server as a systemd service: an own throw-away user, no access to anything but
//! its state directory and the network.
use std::path::Path;
use std::process::Command;

const PROGRAM: &str = "/usr/local/bin/flink-server";
const UNIT: &str = "/etc/systemd/system/flink.service";

fn unit(options: &[String]) -> Result<String, String> {
    let mut start = PROGRAM.to_owned();
    for o in options {
        // Names, numbers, paths and addresses: nothing systemd would expand or split.
        if o.is_empty()
            || !o
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_./:".contains(c))
        {
            return Err(format!("this option cannot be used for a service: {o}"));
        }
        start.push(' ');
        start.push_str(o);
    }
    Ok(format!(
        "[Unit]
Description=Flink server
Wants=network-online.target
After=network-online.target

[Service]
ExecStart={start}
DynamicUser=yes
StateDirectory=flink
Restart=on-failure
RestartSec=5
LimitNOFILE=16384
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX AF_NETLINK
MemoryDenyWriteExecute=yes
CapabilityBoundingSet=
SystemCallFilter=@system-service
UMask=0077

[Install]
WantedBy=multi-user.target
"
    ))
}

fn systemctl(args: &[&str]) -> Result<(), String> {
    let ok = Command::new("systemctl")
        .args(args)
        .status()
        .is_ok_and(|s| s.success());
    ok.then_some(())
        .ok_or_else(|| format!("systemctl {} did not work", args.join(" ")))
}

fn needs_root(what: &str) -> String {
    format!("cannot write {what}. Run this as root, for example with sudo.")
}

/// Copies this program, writes the unit and starts it. Installing again updates both.
pub fn install(options: &[String]) -> Result<String, String> {
    let unit = unit(options)?;
    let own = std::env::current_exe().map_err(|_| "cannot find this program")?;
    if own != Path::new(PROGRAM) {
        // A running program cannot be overwritten, only replaced.
        let fresh = format!("{PROGRAM}.new");
        std::fs::copy(&own, &fresh).map_err(|_| needs_root(PROGRAM))?;
        std::fs::rename(&fresh, PROGRAM).map_err(|_| needs_root(PROGRAM))?;
    }
    std::fs::write(UNIT, unit).map_err(|_| needs_root(UNIT))?;
    systemctl(&["daemon-reload"])?;
    systemctl(&["enable", "flink"])?;
    systemctl(&["restart", "flink"])?;
    Ok(
        "The server runs now and starts with this computer. Its address:\n\n  \
        journalctl -u flink | grep /p2p/ | tail -n 5"
            .to_owned(),
    )
}

pub fn uninstall() -> Result<String, String> {
    systemctl(&["disable", "--now", "flink"])?;
    std::fs::remove_file(UNIT).map_err(|_| needs_root(UNIT))?;
    let _ = std::fs::remove_file(PROGRAM);
    systemctl(&["daemon-reload"])?;
    Ok("The service is gone. Its data is still in /var/lib/private/flink.".to_owned())
}

#[cfg(test)]
mod tests {
    use super::unit;

    #[test]
    fn options_go_into_the_unit_or_are_refused() {
        let options = ["--public-host", "chat.example.org"].map(String::from);
        let text = unit(&options).unwrap_or_default();
        assert!(text.contains("flink-server --public-host chat.example.org\n"));
        for bad in ["a b", "x;y", "$HOME", "%n", "a\nExecStartPre=/bin/sh", ""] {
            assert!(unit(&[bad.to_owned()]).is_err(), "{bad}");
        }
    }
}
