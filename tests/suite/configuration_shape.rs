//! Port of tests/Feature/ConfigurationShapeTest.php. Only the throttle part applies: enum, model and
//! state registries do not exist here (see PARITY.md).

use laravel::testing::prelude::*;
use scarlett::{RateLimit, ThrottlePolicy};

use crate::common::*;

#[laravel::test(app = crate::common::create)]
async fn accepts_numeric_identifiers_in_throttle_configuration(_app: Application) -> laravel::Result<()> {
    let scarlett = engine(|config| {
        config.throttles.insert(
            "0".to_owned(),
            ThrottlePolicy {
                max_requests: 1,
                per_seconds: 60,
            },
        );
    });

    scarlett.config().validate()?;

    let limit = RateLimit::new(&scarlett, "0", "numeric-key")?;
    assert_eq!((limit.max_requests, limit.per_seconds), (1, 60));
    assert_eq!(limit.id().len(), 64);
    assert_ne!(limit.id(), RateLimit::new(&scarlett, "0", "other-key")?.id());

    Ok(())
}
