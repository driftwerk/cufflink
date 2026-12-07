use cufflink_fn::params;
use cufflink_fn::prelude::*;

cufflink_fn::init!();

fn subject(leaf: &str) -> String {
    format!("dw.{}.orders.{leaf}", context::tenant())
}

fn idle_with(status: u16) -> Response {
    event::idle();
    Response::json(&json!({})).with_status(status)
}

cufflink_fn::handler!(ok, |_req: Request| {
    event::set("order.id", "o-7");
    event::set("order.total", 12.5);
    log::info_with("order confirmed", &[("order.id", "o-7".into())]);
    match sql::query("SELECT 1 AS one", &[]) {
        Ok(_) => Response::json(&json!({"ok": true})),
        Err(error) => Response::error_message(500, &error.message),
    }
});

cufflink_fn::handler!(lookup, |_req: Request| {
    match sql::query("SELECT id FROM no_such_table", &[]) {
        Ok(_) => Response::json(&json!({"ok": true})),
        Err(error) => Response::error_message(500, &error.message),
    }
});

cufflink_fn::handler!(refused, |_req: Request| {
    event::error_code("order_closed");
    Response::error_message(422, "order closed")
});

cufflink_fn::handler!(failed, |_req: Request| {
    event::set("order.id", "o-7");
    panic!("the order book is gone")
});

cufflink_fn::handler!(slow, |_req: Request| {
    util::sleep_ms(3_000);
    Response::json(&json!({"ok": true}))
});

cufflink_fn::handler!(gather, |req: Request| {
    let url = req.body()["url"].as_str().unwrap_or_default().to_string();
    let request = http::FetchRequest {
        method: "GET",
        url: &url,
        headers: &[],
        body: None,
    };
    let fetched = http::fetch_many(&[request.clone(), request]);
    Response::json(&json!({
        "fetched": fetched.iter().filter(|fetched| fetched.is_ok()).count()
    }))
});

cufflink_fn::handler!(publish, |_req: Request| {
    match nats::publish(&subject("placed"), "{}") {
        true => Response::json(&json!({"published": true})),
        false => Response::error_message(500, "not published"),
    }
});

cufflink_fn::handler!(consume, |_req: Request| {
    event::set("order.id", "o-7");
    Response::json(&json!({}))
});

cufflink_fn::handler!(consume_always, |_req: Request| {
    Response::error_message(500, "the warehouse is closed")
});

cufflink_fn::handler!(sweep, |_req: Request| idle_with(200));

cufflink_fn::handler!(sweep_failing, |_req: Request| idle_with(500));

cufflink_fn::handler!(sweep_job, |_req: Request| idle_with(200));

cufflink_fn::handler!(flood, |_req: Request| {
    event::set("order.id", "o-7");
    event::set("order.note", "n".repeat(300));
    let keys: Vec<String> = (0..60).map(|n| format!("flood.k{n:02}")).collect();
    let fields: Vec<(&str, event::Value)> = keys
        .iter()
        .zip(0_i64..)
        .map(|(key, n)| (key.as_str(), n.into()))
        .collect();
    event::extend(&fields);
    event::set("cufflink.x", 1);
    event::set("user_id", "u-1");
    event::set("order_id", "o-8");
    Response::json(&json!({}))
});

cufflink_fn::handler!(enqueue, |_req: Request| {
    let headers = json!(event::run_headers()
        .into_iter()
        .map(|(name, value)| [name, value])
        .collect::<Vec<_>>());
    let enqueued = sql::transaction(|tx| {
        tx.query(
            "SELECT _cufflink.outbox_enqueue_own(
                 ARRAY['event'], ARRAY[$1::text], ARRAY[convert_to('{}', 'UTF8')],
                 ARRAY[$2::jsonb], ARRAY[gen_random_uuid()])",
            &params![subject("enqueued"), headers],
        )
    });
    match enqueued {
        Ok(_) => Response::json(&json!({"enqueued": true})),
        Err(error) => Response::error_message(500, &error.message),
    }
});
