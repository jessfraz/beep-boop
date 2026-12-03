use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;

use crate::history::{
    HistoryRequest, HistoryResponse, HistorySource,
    codex::{
        digest,
        tests::{fixture, provider_fixture},
    },
};

#[tokio::test]
async fn native_rollout_recovers_only_paired_renditions_across_reopen() {
    use crate::history::HistoryAssetKind;
    use serde_json::json;

    for compressed in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let home = directory.path().canonicalize().unwrap();
        let sessions = home.join("sessions");
        std::fs::create_dir(&sessions).unwrap();
        let locator = sessions.join("rollout-fixture.jsonl");
        let original = home.join("rendition one.png");
        let first = original.to_str().unwrap();
        let second = "/missing/rendition-two.png";
        let third = "/missing/rendition-three.png";
        let uri = |s: &str| format!("file://{}", s.replace(' ', "%20"));
        let image = |data: &[u8]| json!({"type":"input_image","image_url":format!("data:image/png;base64,{}", STANDARD.encode(data))});
        let bytes = |n: u8| [b"\x89PNG\r\n\x1a\n".as_slice(), &[n; 20]].concat();
        let raw = |kind: &str, payload: Value| json!({"type":kind,"payload":payload});
        let event = |item: Value| {
            raw(
                "event_msg",
                json!({"type":"item_completed","thread_id":"thread-a","turn_id":"turn-a","item":item}),
            )
        };
        let view =
            |id: &str, path: &str| event(json!({"type":"ImageView","id":id,"path":uri(path)}));
        let call = |id: &str, path: &str| {
            raw(
                "response_item",
                json!({"type":"custom_tool_call","call_id":id,"input":format!("await view({path:?})")}),
            )
        };
        let output = |id: &str, images: Vec<Value>| {
            raw(
                "response_item",
                json!({"type":"custom_tool_call_output","call_id":id,"output":images}),
            )
        };
        let user = json!({"type":"userMessage","id":"attachment","content":[{"type":"text","text":"two pictures"},{"type":"localImage","path":first},{"type":"localImage","path":second},{"type":"localImage","path":third}]});
        let mut rows = vec![
            raw("session_meta", json!({"id":"thread-a"})),
            raw(
                "event_msg",
                json!({"type":"task_started","turn_id":"turn-a"}),
            ),
            call("uncatalogued", second),
            view("not-in-native-items", second),
            output("uncatalogued", vec![image(&bytes(8))]),
            call("denied", "/missing/.env.png"),
            view("denied", "/missing/.env.png"),
            output("denied", vec![image(&bytes(9))]),
            call("c1", first),
            view("view", first),
            output("c1", vec![image(&bytes(1))]),
            call("c2", first),
            view("amb-one", first),
            view("amb-two", second),
            output("c2", vec![image(&bytes(2)), image(&bytes(3))]),
            call("c3", first),
            view("wrong-call", first),
            output("other-call", vec![image(&bytes(3))]),
            output("c3", vec![]),
            raw(
                "response_item",
                json!({"type":"message","role":"user","content":[
                    {"type":"input_text","text":"two pictures"},
                    {"type":"input_text","text":format!("<image name=[Image #1] path=\"{first}\">")},image(&bytes(4)),{"type":"input_text","text":"</image>"},
                    {"type":"input_text","text":format!("<image name=[Image #2] path=\"{second}\">")},image(&bytes(5)),{"type":"input_text","text":"</image>"}
                ]}),
            ),
            raw(
                "response_item",
                json!({"type":"message","role":"developer","content":[{"type":"input_text","text":"synthetic instructions"}]}),
            ),
            event(
                json!({"type":"UserMessage","id":"attachment","content":[{"type":"text","text":"two pictures"},{"type":"local_image","path":first},{"type":"local_image","path":second},{"type":"local_image","path":third}]}),
            ),
        ];
        rows.push(event(json!({"type":"UserMessage","id":"unpaired","content":[{"type":"local_image","path":second}]})));
        let lines = rows
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        if compressed {
            use std::io::Write;
            let mut child = std::process::Command::new("node")
                .args(["-e", "const fs=require('node:fs'),z=require('node:zlib'); fs.writeFileSync(process.argv[1],z.zstdCompressSync(fs.readFileSync(0)))"])
                .arg(locator.with_added_extension("zst")).stdin(std::process::Stdio::piped()).spawn().unwrap();
            child
                .stdin
                .take()
                .unwrap()
                .write_all(lines.as_bytes())
                .unwrap();
            assert!(child.wait().unwrap().success());
        } else {
            std::fs::write(&locator, lines).unwrap();
        }
        let item = |id: &str, path: &str| json!({"type":"imageView","id":id,"path":path});
        let mut native = provider_fixture(vec![
            item("view", first),
            item("amb-one", first),
            item("amb-two", second),
            item("wrong-call", first),
            user.clone(),
            json!({"type":"userMessage","id":"unpaired","content":[{"type":"localImage","path":second}]}),
        ]);
        native["threads"][0]["path"] = json!(locator);
        let source = fixture(&home, &native);
        let read = || HistoryRequest::Read {
            thread_id: "thread-a".into(),
            cursor: None,
        };
        let HistoryResponse::Read {
            items,
            gaps,
            source_exhausted,
            complete,
            ..
        } = source.request(read()).await.unwrap()
        else {
            panic!("expected read")
        };
        assert!(source_exhausted && !complete);
        assert_eq!(items.len(), 6);
        let expected = [(bytes(1), first), (bytes(4), first), (bytes(5), second)];
        let refs: Vec<_> = items.iter().flat_map(|i| &i.assets).collect();
        assert_eq!(
            refs.len(),
            3,
            "retained renditions for one image view and two user attachments"
        );
        for absent in [bytes(8), bytes(9)] {
            assert!(
                !home.join("private-cache").join(digest(&absent)).exists(),
                "a rendition outside requested native references reached the private cache"
            );
        }
        assert_eq!(items[4].data, user);
        assert_eq!(
            gaps.iter()
                .filter_map(|g| g.item_id.as_deref())
                .collect::<Vec<_>>(),
            ["amb-one", "amb-two", "wrong-call", "attachment", "unpaired"]
        );
        drop(source);
        let reopened = fixture(&home, &native);
        for (asset, (bytes, original)) in refs.into_iter().zip(expected) {
            assert_eq!(
                serde_json::to_value(asset).unwrap()["source_path"],
                original
            );
            assert!(matches!(asset.kind, HistoryAssetKind::InlineMedia));
            assert_eq!(asset.sha256.as_deref(), Some(digest(&bytes).as_str()));
            let HistoryResponse::Asset { data_base64, .. } = reopened
                .request(HistoryRequest::Asset {
                    thread_id: "thread-a".into(),
                    path: asset.path.clone(),
                    offset: 0,
                })
                .await
                .unwrap()
            else {
                panic!("expected asset")
            };
            assert_eq!(STANDARD.decode(data_base64).unwrap(), bytes);
        }
        let HistoryResponse::Read { items: again, .. } = reopened.request(read()).await.unwrap()
        else {
            panic!("expected read")
        };
        assert_eq!(
            serde_json::to_vec(&again).unwrap(),
            serde_json::to_vec(&items).unwrap()
        );
        std::fs::write(first, b"restored original").unwrap();
        let HistoryResponse::Read {
            items: restored, ..
        } = reopened.request(read()).await.unwrap()
        else {
            panic!("expected read")
        };
        let original_asset = &restored[0].assets[0];
        assert!(matches!(original_asset.kind, HistoryAssetKind::LocalMedia));
        assert_eq!(
            original_asset.sha256.as_deref(),
            Some(digest(b"restored original").as_str())
        );
        assert!(
            serde_json::to_value(original_asset)
                .unwrap()
                .get("source_path")
                .is_none()
        );
        assert_ne!(restored[0].version, items[0].version);
        std::fs::remove_file(first).unwrap();

        let outside = home.join("foreign.jsonl");
        let physical = if compressed {
            locator.with_added_extension("zst")
        } else {
            locator.clone()
        };
        std::fs::rename(
            &physical,
            if compressed {
                outside.with_added_extension("zst")
            } else {
                outside.clone()
            },
        )
        .unwrap();
        native["threads"][0]["path"] = json!(outside);
        let foreign = fixture(&home, &native);
        let HistoryResponse::Read {
            items: untrusted, ..
        } = foreign.request(read()).await.unwrap()
        else {
            panic!("expected read")
        };
        assert!(untrusted.iter().all(|item| item.assets.is_empty()));
    }
}
