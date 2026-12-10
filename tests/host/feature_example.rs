//! Port of scarlett.test tests/Feature/ExampleTest.php.

use laravel::testing::prelude::*;

#[laravel::test(app = crate::support::create)]
async fn returns_host_status_on_the_home_route(app: Application) -> laravel::Result<()> {
    app.get("/")
        .await
        .assert_ok()
        .assert_exact_json(json!({ "application": "Scarlett test host", "tests_ui": "Pending design" }));

    app.get("/up").await.assert_ok();

    Ok(())
}
