use cufflink_fn::prelude::*;

cufflink_fn::init!();

cufflink_fn::handler!(read, |req: Request| {
    let key = req.body()["key"].as_str().unwrap_or_default();
    let read = config::try_get(key);
    Response::json(&json!({
        "unreadable": read.is_err(),
        "value": read.ok().flatten(),
    }))
});
