use std::{env, fs, os::unix::fs::PermissionsExt, path::PathBuf, process::Command};

use agent_cli::{host::Executor, protocol::HostCommand};
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Receipt {
    LegacyWorkerAbsent { absent: bool },
    Failed,
}

const REQUEST: &str = r#"{"type":"inspect_legacy_worker","binding":{"host_id":"11111111-1111-4111-8111-111111111111","session_id":"session:22222222-2222-4222-8222-222222222222","window_id":"window:33333333-3333-4333-8333-333333333333","block_id":"block:44444444-4444-4444-8444-444444444444"}}"#;

#[tokio::test]
async fn only_definitive_absence_on_the_recorded_rex_host_can_release_a_worker() {
    const FIXTURE: &str = "BEEP_BOOP_TEST_LEGACY_REX";
    if let Some(directory) = env::var_os(FIXTURE).map(PathBuf::from) {
        let executor = Executor::new(&directory);
        for (mode, expected) in [
            ("present", Receipt::LegacyWorkerAbsent { absent: false }),
            ("missing", Receipt::LegacyWorkerAbsent { absent: true }),
            ("denied", Receipt::Failed),
            ("different_session", Receipt::Failed),
            ("different_host", Receipt::Failed),
            ("restarted", Receipt::Failed),
            ("unavailable", Receipt::Failed),
        ] {
            fs::write(directory.join("mode"), mode).unwrap();
            let request: HostCommand = serde_json::from_str(REQUEST).unwrap();
            let result = executor.execute(request).await;
            let receipt: Receipt =
                serde_json::from_slice(&serde_json::to_vec(&result).unwrap()).unwrap();
            assert_eq!(receipt, expected, "{mode} produced {result:?}");
        }
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let program = directory.path().join("rex");
    fs::write(&program, r#"#!/bin/sh
set -eu
read -r mode < "$BEEP_BOOP_TEST_LEGACY_REX/mode" || :
[ "$1" = --autostart=false ] && [ "$2" = --timeout ] && [ "$3" = 8s ] || exit 5
shift 3
session=session:22222222-2222-4222-8222-222222222222
case "$1" in
whoami)
    host=11111111-1111-4111-8111-111111111111
    instance=55555555-5555-4555-8555-555555555555
    [ "$mode" != different_host ] || host=66666666-6666-4666-8666-666666666666
    if [ "$mode" = restarted ] && [ -f "$BEEP_BOOP_TEST_LEGACY_REX/restarted" ]; then instance=77777777-7777-4777-8777-777777777777; fi
    printf '{"host_id":"%s","instance_id":"%s","rex_version":"fixture"}\n' "$host" "$instance"
    ;;
api)
    [ "$2" = call ] && [ "$3" = session.view ] && [ "$4" = "{\"session_id\":\"$session\"}" ] || exit 6
    case "$mode" in
    present) printf '{"session_id":"%s","windows":[]}\n' "$session";;
    different_session) printf '{"session_id":"session:88888888-8888-4888-8888-888888888888"}\n';;
    missing|restarted|different_host)
        [ "$mode" != restarted ] || : > "$BEEP_BOOP_TEST_LEGACY_REX/restarted"
        printf 'Error: session %s not found (status=404 code=session_not_found)\n' "$session" >&2; exit 3;;
    denied) printf 'Error: inspection denied (status=403 code=session_not_found)\n' >&2; exit 3;;
    *) exit 4;;
    esac
    ;;
*) exit 7;;
esac
"#).unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
    // Scope PATH and Rex entirely to the fixture process.
    let output = Command::new(env::current_exe().unwrap())
        .arg("--exact")
        .arg("only_definitive_absence_on_the_recorded_rex_host_can_release_a_worker")
        .arg("--nocapture")
        .env(FIXTURE, directory.path())
        .env("PATH", directory.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
