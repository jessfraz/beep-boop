#!/bin/bash
set -euo pipefail

phase=${1:-all}
usage() {
  printf 'Usage: %s [all|host|simulator|simulator-core|simulator-performance|simulator-ui|simulator-ui-controls|simulator-ui-history|simulator-ui-lifecycle|simulator-ui-autocorrection|simulator-ui-keyboard-app-switch]\n' "$0" >&2
}
if (( $# > 1 )); then
  usage
  exit 64
fi
suites=(core performance rendering)
case "$phase" in
  all|host|simulator) ;;
  simulator-core) suites=(core) ;;
  simulator-performance) suites=(performance) ;;
  simulator-ui|simulator-ui-controls|simulator-ui-history|simulator-ui-lifecycle) suites=(rendering) ;;
  simulator-ui-autocorrection) suites=(autocorrection) ;;
  simulator-ui-keyboard-app-switch) suites=(keyboard-app-switch) ;;
  *) usage; exit 64 ;;
esac

native_dir=$(cd "$(dirname "$0")/.." && pwd)
repo_root=$(cd "$native_dir/.." && pwd)
mkdir -p "$repo_root/target/ios-validation"
run_dir=$(mktemp -d "$repo_root/target/ios-validation/run.XXXXXX")
printf 'Native validation output: %s\n' "$run_dir"
printf 'Native validation phase: %s\n' "$phase"
performance_test=pagedHistoryAndStreamingPreparationRemainBoundedAndKeepCanonicalIdentity
# These longer interactions own app switches, suspension and the system
# keyboard. The other history tests remain a complementary group, so newly
# added tests still run without updating this list.
autocorrection_test=testSendClearsAnUnacceptedAutocorrectionAndKeepsNewIdenticalTyping
keyboard_app_switch_test=testSendClearsTheFocusedDraftImmediatelyAfterAnAppSwitch
ui_lifecycle_tests=(
  testPagedHistoryKeepsFollowingTheLiveTailWhileTypingAndSending
  testForegroundAndRelaunchKeepNewTypingWithoutRestoringSentText
  testSendClearsVisibleTextAfterReturningToTheForeground
  testSendClearsVisibleTextAfterActualSuspension
  testShareExtensionSavesAnUnsentDraftAndHostImportsItOnceAfterRelaunch
  testWholeMessageCopyAndPartialNativeSelectionPasteThroughComposer
  "$autocorrection_test"
  "$keyboard_app_switch_test"
)
ui_options=(-test-timeouts-enabled YES)
for test in "$autocorrection_test" "$keyboard_app_switch_test"; do
  ui_options+=("-skip-testing:AgentUITests/HistoryInteractionTests/$test")
done
case "$phase" in
  all|simulator|simulator-ui) suites+=(autocorrection keyboard-app-switch) ;;
esac
case "$phase" in
  simulator-ui-controls) ui_options+=(-skip-testing:AgentUITests/HistoryInteractionTests) ;;
  simulator-ui-history)
    ui_options+=(-only-testing:AgentUITests/HistoryInteractionTests)
    for test in "${ui_lifecycle_tests[@]}"; do
      ui_options+=("-skip-testing:AgentUITests/HistoryInteractionTests/$test")
    done
    ;;
  simulator-ui-lifecycle)
    for test in "${ui_lifecycle_tests[@]}"; do
      ui_options+=("-only-testing:AgentUITests/HistoryInteractionTests/$test")
    done
    ;;
esac
if [[ "$phase" == all || "$phase" == host ]]; then
  plutil -lint "$native_dir/Agent.xcodeproj/project.pbxproj" \
    "$native_dir/AgentApp/PrivacyInfo.xcprivacy" "$native_dir/TestFlightExport.plist" \
    "$native_dir/AgentApp/Info.plist" "$native_dir/AgentApp/Agent.entitlements" \
    "$native_dir/ShareExtension/Info.plist" "$native_dir/ShareExtension/Share.entitlements"

  # Rust's exporter owns Generated.swift and its formatting.
  xcrun swift-format lint --strict "$native_dir/Package.swift"
  find "$native_dir/AgentApp" "$native_dir/ShareExtension" "$native_dir/Sources" "$native_dir/Tests" \
    -name '*.swift' ! -name Generated.swift -print0 \
    | xargs -0 xcrun swift-format lint --strict
  mkdir "$run_dir/macos-rendered"
  # Native captures block MainActor. Run them apart from async lifecycle tests
  # so rendering time cannot consume a network assertion's deadline.
  swift test --package-path "$native_dir" --scratch-path "$run_dir/macos" \
    --skip NativeRenderingTests --attachments-path "$run_dir/macos-rendered"
  swift test --package-path "$native_dir" --scratch-path "$run_dir/macos" \
    --filter NativeRenderingTests \
    --attachments-path "$run_dir/macos-rendered"
  swift test --configuration release --package-path "$native_dir" \
    --scratch-path "$run_dir/macos" --filter "$performance_test" \
    --attachments-path "$run_dir/macos-rendered"
  xcodebuild -quiet -project "$native_dir/Agent.xcodeproj" -scheme Agent \
    -destination 'generic/platform=iOS Simulator' \
    -derivedDataPath "$run_dir/app" ONLY_ACTIVE_ARCH=NO CODE_SIGNING_ALLOWED=NO build
fi
if [[ "$phase" == host ]]; then
  exit 0
fi

xcrun simctl list runtimes --json > "$run_dir/runtimes.json"
xcrun simctl list devicetypes --json > "$run_dir/device-types.json"
python3 - "$run_dir" "$native_dir" <<'PY'
import json
import os
import sys
from pathlib import Path
from xml.sax.saxutils import escape

run = Path(sys.argv[1])


def version(value: str) -> tuple[int, int, int]:
    parts = [int(part) for part in value.split(".")]
    return tuple((parts + [0, 0, 0])[:3])


runtimes = sorted(
    (runtime for runtime in json.loads((run / "runtimes.json").read_text())["runtimes"]
     if runtime.get("isAvailable")
     and runtime["identifier"].startswith("com.apple.CoreSimulator.SimRuntime.iOS-")
     and version(runtime["version"]) >= (18, 0, 0)),
    key=lambda runtime: version(runtime["version"]), reverse=True,
)
requested_runtime = os.environ.get("IOS_SIMULATOR_RUNTIME")
if requested_runtime is not None:
    runtimes = [runtime for runtime in runtimes if runtime["identifier"] == requested_runtime]
    if not runtimes:
        sys.exit(f"Requested iOS Simulator runtime is not installed and available: {requested_runtime}")
devices = json.loads((run / "device-types.json").read_text())["devicetypes"]
for runtime in runtimes:
    major, minor, patch = version(runtime["version"])
    packed_version = (major << 16) | (minor << 8) | patch
    supported = ({device["identifier"] for device in runtime["supportedDeviceTypes"]}
                 if "supportedDeviceTypes" in runtime else None)
    device = next((device for device in devices
                   if device.get("productFamily") == "iPhone"
                   and (supported is None or device["identifier"] in supported)
                   and device["minRuntimeVersion"] <= packed_version <= device["maxRuntimeVersion"]), None)
    if device is not None:
        (run / "simulator-selection").write_text(f'{runtime["identifier"]}\t{device["identifier"]}\n')
        print(f'Using {device["name"]} with {runtime["name"]}')
        break
else:
    sys.exit("No available installed iOS Simulator runtime with a compatible iPhone. Install one in Xcode before running native checks.")

# Opening the package as a workspace root exposes its real test scheme.
# The app project's dependency scheme has no package tests.
workspace = run / "NativeTests.xcworkspace"
workspace.mkdir()
native = escape(sys.argv[2], {'"': "&quot;"})
(workspace / "contents.xcworkspacedata").write_text(
    f'<?xml version="1.0" encoding="UTF-8"?>\n'
    f'<Workspace version="1.0"><FileRef location="absolute:{native}" /></Workspace>\n'
)
PY

IFS=$'\t' read -r runtime_id device_type_id < "$run_dir/simulator-selection"
simulator_id=
cleanup() {
  local status=$?
  trap - EXIT
  if [[ -n "$simulator_id" ]]; then
    xcrun simctl shutdown "$simulator_id" >/dev/null 2>&1 || true
    if ! xcrun simctl delete "$simulator_id"; then
      printf 'Could not remove task-owned simulator %s\n' "$simulator_id" >&2
      status=1
    fi
  fi
  if (( status != 0 )); then
    local suite bundle
    for bundle in "$run_dir"/ios-*-tests.xcresult; do
      if [[ -d "$bundle" ]]; then
        suite=${bundle##*/ios-}
        suite=${suite%-tests.xcresult}
        printf 'iOS Simulator %s result:\n' "$suite" >&2
        if ! xcrun xcresulttool get test-results summary --path "$bundle" --compact \
          | tee "$run_dir/ios-$suite-summary.json"; then
          printf 'Could not summarize %s\n' "$bundle" >&2
        fi
        if ! python3 - "$bundle" "$run_dir/ios-$suite-summary.json" \
          "$run_dir/ios-$suite-failures" <<'PY'
import json
from pathlib import Path
import subprocess
import sys

bundle, summary, output = sys.argv[1:]
summary_data = Path(summary).read_bytes()
output = Path(output)
output.mkdir(parents=True, exist_ok=True)
(output / "summary.json").write_bytes(summary_data)
failures = json.loads(summary_data).get("testFailures", [])
test_ids = sorted({failure["testIdentifierString"] for failure in failures})
status = 0
for index, test_id in enumerate(test_ids):
    # --only-failures omits screenshots explicitly attached by a failing test.
    # Select its images/details; full recordings stay in the result bundle.
    for extension in ("png", "txt"):
        result = subprocess.run([
            "xcrun", "xcresulttool", "export", "attachments", "--path", bundle,
            "--test-id", test_id, "--filter", f"*.{extension}",
            "--output-path", str(output / str(index) / extension),
        ])
        status = status or result.returncode
sys.exit(status)
PY
        then
          printf 'Could not export failure attachments from %s\n' "$bundle" >&2
        fi
      fi
    done
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

simulator_id=$(xcrun simctl create "Agent native checks $(basename "$run_dir")" "$device_type_id" "$runtime_id")
xcrun simctl boot "$simulator_id"
xcrun simctl bootstatus "$simulator_id" -b
run_ui_tests() {
  local suite=$1
  shift
  # App Group access is enforced in the simulator too. Ad-hoc signing
  # supplies real entitlements without an Apple account or profile.
  xcodebuild -quiet -project "$native_dir/Agent.xcodeproj" -scheme Agent \
    -destination "platform=iOS Simulator,id=$simulator_id" -destination-timeout 60 \
    -parallel-testing-enabled NO -derivedDataPath "$run_dir/app" \
    -resultBundlePath "$run_dir/ios-$suite-tests.xcresult" "$@" \
    CODE_SIGNING_ALLOWED=YES CODE_SIGN_STYLE=Manual CODE_SIGN_IDENTITY=- DEVELOPMENT_TEAM= test
}
result_suites=()
for suite in "${suites[@]}"; do
  passed_suite=$suite
  case "$suite" in
    core)
      xcodebuild -quiet -workspace "$run_dir/NativeTests.xcworkspace" -scheme AgentCoreTests \
        -destination "platform=iOS Simulator,id=$simulator_id" -destination-timeout 60 \
        -parallel-testing-enabled NO -derivedDataPath "$run_dir/tests" \
        -resultBundlePath "$run_dir/ios-core-tests.xcresult" CODE_SIGNING_ALLOWED=NO test
      ;;
    performance)
      xcodebuild -quiet -workspace "$run_dir/NativeTests.xcworkspace" -scheme AgentCoreTests \
        -configuration Release -only-testing:"AgentCoreTests/$performance_test()" \
        -destination "platform=iOS Simulator,id=$simulator_id" -destination-timeout 60 \
        -parallel-testing-enabled NO -derivedDataPath "$run_dir/tests" \
        -resultBundlePath "$run_dir/ios-performance-tests.xcresult" \
        CODE_SIGNING_ALLOWED=NO ENABLE_TESTABILITY=YES test
      ;;
    rendering)
      run_ui_tests rendering "${ui_options[@]}" \
        -retry-tests-on-failure -test-iterations 2 -test-repetition-relaunch-enabled YES
      ;;
    autocorrection|keyboard-app-switch)
      if [[ "$suite" == autocorrection ]]; then
        test=$autocorrection_test
      else
        test=$keyboard_app_switch_test
      fi
      for attempt in 1 2; do
        # Pending corrections teach the system keyboard. Start with the new
        # simulator in a dedicated phase, and erase it before reuse or retry.
        if [[ "$suite" != "${suites[0]}" ]] || (( attempt > 1 )); then
          xcrun simctl shutdown "$simulator_id" >/dev/null 2>&1 || true
          xcrun simctl erase "$simulator_id"
          xcrun simctl boot "$simulator_id"
          xcrun simctl bootstatus "$simulator_id" -b
        fi
        passed_suite="$suite-attempt-$attempt"
        if run_ui_tests "$passed_suite" -test-timeouts-enabled YES \
          "-only-testing:AgentUITests/HistoryInteractionTests/$test"; then
          break
        fi
        if (( attempt == 2 )); then exit 1; fi
      done
      ;;
  esac
  result_suites+=("$passed_suite")
done
for bundle in "$run_dir"/ios-*-tests.xcresult; do
  suite=${bundle##*/ios-}
  suite=${suite%-tests.xcresult}
  xcrun xcresulttool get test-results summary --path "$bundle" \
    --compact > "$run_dir/ios-$suite-summary.json"
done
for suite in "${result_suites[@]}"; do
  python3 - "$run_dir/ios-$suite-summary.json" "$suite" <<'PY'
import json
import sys
from pathlib import Path

summary = json.loads(Path(sys.argv[1]).read_text())
if summary["result"] != "Passed" or summary["passedTests"] <= 0 or summary["failedTests"] != 0:
    sys.exit(f'iOS tests did not produce a nonempty passing result: {summary}')
print(f'iOS Simulator {sys.argv[2]}: {summary["passedTests"]}/{summary["totalTestCount"]} tests passed')
PY
done
