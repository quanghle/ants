//! Tests of the GitHub sign-in against a stub GitHub: the redirect, the exchange of the code and the read of the user.

use super::*;
use crate::oidc::github::Github;
use crate::oidc::state::Pkce;
use crate::oidc::{Link, Provider};

const REDIRECT: &str = "https://app.example/auth/github/callback";

fn github(url: &str) -> Github {
    Github::at("gh-client", "gh-secret".to_owned(), REDIRECT, &format!("{url}/"), &format!("{url}/api"))
}

#[test]
fn the_authorization_url_asks_for_no_scope_and_carries_pkce() {
    let pkce = Pkce::from_verifier("v".repeat(43));
    let url = github("https://gh.example").authorization_url("st.ate", &pkce);
    let (base, query) = url.split_once('?').unwrap();
    assert_eq!(base, "https://gh.example/login/oauth/authorize");
    for (name, want) in [
        ("client_id", "gh-client"),
        ("redirect_uri", REDIRECT),
        ("scope", ""),
        ("state", "st.ate"),
        ("code_challenge", pkce.challenge.as_str()),
        ("code_challenge_method", "S256"),
    ] {
        assert_eq!(field(query, name).as_deref(), Some(want), "{name} in {query}");
    }
    assert!(!url.contains("gh-secret"));
    let hosted = Github::new("c", "s".to_owned(), REDIRECT).authorization_url("s", &pkce);
    assert!(hosted.starts_with("https://github.com/login/oauth/authorize?"));
}

#[tokio::test]
async fn github_signs_a_person_in_by_the_numeric_id_not_the_login() {
    let (url, seen) = stub(|what, _, _| match what {
        "POST /login/oauth/access_token" => {
            (200, json!({"access_token": "gho_tok", "token_type": "bearer"}).to_string())
        }
        "GET /api/user" => (200, json!({"id": 583_231, "login": "octocat", "email": "o@x.example"}).to_string()),
        _ => (404, String::new()),
    })
    .await;
    let identity = github(&url).identity("the-code", "the-verifier").await.unwrap();
    assert_eq!(identity.provider, Provider::Github);
    assert_eq!(identity.link, Link::Github { id: "583231".to_owned() });
    assert_eq!(identity.link.key(), ("github", "583231"));
    assert_eq!(identity.hint.as_deref(), Some("octocat"));
    assert_eq!((identity.email, identity.hosted_domain), (None, None));

    let seen = seen.lock().unwrap();
    let (_, _, body) = &seen[0];
    for (name, want) in [
        ("client_id", "gh-client"),
        ("client_secret", "gh-secret"),
        ("code", "the-code"),
        ("code_verifier", "the-verifier"),
        ("redirect_uri", REDIRECT),
    ] {
        assert_eq!(field(body, name).as_deref(), Some(want), "{name} in {body}");
    }
    assert_eq!(seen[1].1.as_deref(), Some("Bearer gho_tok"));
}

#[tokio::test]
async fn a_code_github_refuses_fails_the_sign_in_even_as_a_200() {
    let (url, _) =
        stub(|_, _, _| (200, json!({"error": "bad_verification_code", "error_description": "gh-secret"}).to_string()))
            .await;
    let error = format!("{:#}", github(&url).identity("c", "v").await.unwrap_err());
    assert!(error.contains("bad_verification_code") && !error.contains("gh-secret"), "{error}");
}

#[tokio::test]
async fn an_answer_without_a_token_or_a_user_id_fails_the_sign_in() {
    for user in [json!({"login": "x"}), json!({"id": 0}), json!({"id": "7"}), json!([])] {
        let (url, _) = stub(move |what, _, _| match what {
            "POST /login/oauth/access_token" => (200, json!({"access_token": "t"}).to_string()),
            _ => (200, user.to_string()),
        })
        .await;
        assert!(github(&url).identity("c", "v").await.is_err());
    }
    let (url, _) = stub(|_, _, _| (200, json!({"access_token": ""}).to_string())).await;
    assert!(github(&url).identity("c", "v").await.is_err());
    let (url, _) = stub(|what, _, _| match what {
        "POST /login/oauth/access_token" => (200, json!({"access_token": "t"}).to_string()),
        _ => (401, String::new()),
    })
    .await;
    assert!(github(&url).identity("c", "v").await.unwrap_err().to_string().contains("401"));
}
