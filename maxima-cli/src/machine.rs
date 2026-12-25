//! Non-interactive commands for other launchers that drive maxima-cli as a
//! subprocess. Each prints JSON objects on stdout, one per line, every one
//! carrying an `event` key. Log lines are still printed and never begin with
//! `{`, so a caller keeps the lines that parse as JSON and ignores the rest.

use std::{path::PathBuf, time::Duration};

use anyhow::{bail, Result};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

use maxima::{
    content::{downloader::ZipDownloader, manager::QueuedGameBuilder},
    core::{
        auth::{context::AuthContext, nucleus_token_exchange},
        clients::JUNO_PC_CLIENT_ID,
        library::OwnedTitle,
        service_layer::{
            ServiceGame, ServiceGameImagesRequestBuilder, ServiceImageRendition,
            ServiceLayerClient, SERVICE_REQUEST_GAMEIMAGES,
        },
        LockedMaxima,
    },
    util::registry::parse_partial_registry_path,
};

pub const LOGIN_CALLBACK_PORT: u16 = 31033;

pub fn emit(value: Value) {
    println!("{}", value);
}

pub fn emit_error(code: &str, message: &str) {
    emit(json!({ "event": "error", "code": code, "message": message }));
}

async fn user_json(maxima_arc: &LockedMaxima) -> Result<Value> {
    let maxima = maxima_arc.lock().await;
    let user = maxima.local_user().await?;
    let player = user.player().as_ref();

    Ok(json!({
        "id": user.id(),
        "display_name": player.map(|p| p.display_name().to_owned()),
        "unique_name": player.map(|p| p.unique_name().to_owned()),
    }))
}

pub async fn is_logged_in(maxima_arc: &LockedMaxima) -> Result<bool> {
    let maxima = maxima_arc.lock().await;
    let mut auth_storage = maxima.auth_storage().lock().await;
    Ok(auth_storage.logged_in().await?)
}

pub async fn status(maxima_arc: LockedMaxima) -> Result<()> {
    let logged_in = is_logged_in(&maxima_arc).await.unwrap_or(false);
    let user = if logged_in {
        user_json(&maxima_arc).await.ok()
    } else {
        None
    };

    emit(json!({ "event": "status", "logged_in": logged_in, "user": user }));
    Ok(())
}

/// Waits for the sign-in page's final redirect to be handed to us as
/// `GET /auth?code=...` on localhost, the same request maxima-bootstrap makes
/// when it handles the `qrc:` link.
async fn wait_for_login_code() -> Result<String> {
    let listener = TcpListener::bind(("127.0.0.1", LOGIN_CALLBACK_PORT)).await?;

    loop {
        let (mut socket, _) = listener.accept().await?;
        let mut line = String::new();
        {
            let (read, _) = socket.split();
            BufReader::new(read).read_line(&mut line).await?;
        }

        let path = line.split_whitespace().nth(1).unwrap_or_default().to_owned();
        let code = path
            .strip_prefix("/auth")
            .and_then(|rest| rest.split_once('?'))
            .and_then(|(_, query)| {
                query
                    .split('&')
                    .filter_map(|pair| pair.split_once('='))
                    .find(|(key, _)| *key == "code")
                    .map(|(_, value)| value.to_owned())
            });

        let (status, body) = match code {
            Some(_) => ("200 OK", "Signed in. You can close this page."),
            None => ("400 Bad Request", "No sign-in code in this request."),
        };
        let response = format!(
            "HTTP/1.1 {}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            status,
            body.len(),
            body
        );
        socket.write_all(response.as_bytes()).await.ok();
        socket.shutdown().await.ok();

        if let Some(code) = code {
            return Ok(code);
        }
    }
}

pub async fn login(maxima_arc: LockedMaxima, open_browser: bool) -> Result<()> {
    let mut context = AuthContext::new()?;
    let url = context.nucleus_auth_url(JUNO_PC_CLIENT_ID, "code")?;

    emit(json!({
        "event": "login_url",
        "url": url,
        "callback": format!("http://127.0.0.1:{}/auth", LOGIN_CALLBACK_PORT),
        "redirect_prefix": "qrc:/html/login_successful.html",
    }));

    if open_browser {
        open::that(&url).ok();
    }

    let code = wait_for_login_code().await?;
    context.set_code(&code);

    let token = nucleus_token_exchange(&context).await?;
    {
        let maxima = maxima_arc.lock().await;
        let mut auth_storage = maxima.auth_storage().lock().await;
        auth_storage.add_account(&token).await?;
    }

    let user = user_json(&maxima_arc).await?;
    emit(json!({ "event": "logged_in", "user": user }));
    Ok(())
}

pub async fn logout(maxima_arc: LockedMaxima) -> Result<()> {
    let maxima = maxima_arc.lock().await;
    let mut auth_storage = maxima.auth_storage().lock().await;
    auth_storage.logout()?;
    emit(json!({ "event": "logged_out" }));
    Ok(())
}

fn rendition_path(rendition: &Option<ServiceImageRendition>, preferred: &[&str]) -> Option<String> {
    let value = serde_json::to_value(rendition.as_ref()?).ok()?;
    preferred
        .iter()
        .chain(["largestImage"].iter())
        .find_map(|key| value.get(key)?.get("path")?.as_str().map(str::to_owned))
        .or_else(|| value.get("path")?.as_str().map(str::to_owned))
        .filter(|path| !path.is_empty())
}

fn images_json(game: &ServiceGame) -> Value {
    json!({
        "cover": rendition_path(game.pack_art(), &["aspect9x16Image", "aspect1x1Image"]),
        "art": rendition_path(game.key_art(), &["aspect16x9Image", "aspect2x1Image", "aspect10x3Image"]),
        "logo": rendition_path(game.primary_logo(), &[]),
    })
}

async fn fetch_images(service_layer: &ServiceLayerClient, slug: &str, locale: &str) -> Value {
    let request = match ServiceGameImagesRequestBuilder::default()
        .should_fetch_context_image(true)
        .should_fetch_backdrop_images(true)
        .game_slug(slug.to_owned())
        .locale(locale.to_owned())
        .build()
    {
        Ok(request) => request,
        Err(_) => return Value::Null,
    };

    let game: Result<Option<ServiceGame>, _> = service_layer
        .request(SERVICE_REQUEST_GAMEIMAGES, request)
        .await;

    match game {
        Ok(Some(game)) => images_json(&game),
        _ => Value::Null,
    }
}

async fn title_json(title: &OwnedTitle) -> Value {
    let base = title.base_offer();
    let offer = base.offer();
    let installed = base.is_installed().await;

    let install_path = if installed {
        match offer.install_check_override() {
            Some(check) => parse_partial_registry_path(check)
                .await
                .ok()
                .map(|path| path.to_string_lossy().into_owned()),
            None => None,
        }
    } else {
        None
    };

    let installed_version = if installed {
        base.installed_version().await.ok()
    } else {
        None
    };

    let downloads = offer.downloads();
    let live = if downloads.len() == 1 {
        downloads.first()
    } else {
        downloads.iter().find(|item| item.download_type() == "LIVE")
    };

    let dlc: Vec<Value> = title
        .extra_offers()
        .iter()
        .map(|extra| {
            json!({
                "slug": extra.slug(),
                "offer_id": extra.offer_id(),
                "name": extra.offer().display_name(),
            })
        })
        .collect();

    json!({
        "slug": base.slug(),
        "name": title.name(),
        "offer_id": base.offer_id(),
        "content_id": offer.content_id(),
        "installed": installed,
        "install_path": install_path,
        "installed_version": installed_version,
        "latest_version": live.map(|item| item.version().to_owned()),
        "has_cloud_save": offer.has_cloud_save(),
        "dlc": dlc,
    })
}

pub async fn list_games(maxima_arc: LockedMaxima, with_images: bool) -> Result<()> {
    let mut maxima = maxima_arc.lock().await;
    let service_layer = maxima.service_layer().clone();
    let locale = maxima.locale().short_str().to_owned();

    let titles = maxima.mut_library().games().await?.clone();
    drop(maxima);

    let mut games = Vec::with_capacity(titles.len());
    for title in &titles {
        let mut game = title_json(title).await;

        if with_images {
            // The library answer sometimes carries the art already.
            let base_item = title.base_offer().product().product().base_item();
            let mut images = images_json(base_item);
            if images.get("cover").map_or(true, Value::is_null)
                && images.get("art").map_or(true, Value::is_null)
            {
                images = fetch_images(&service_layer, title.base_offer().slug(), &locale).await;
            }
            game["images"] = images;
        }

        games.push(game);
    }

    emit(json!({ "event": "games", "games": games }));
    Ok(())
}

struct ResolvedBuild {
    offer_id: String,
    build_id: String,
    version: Option<String>,
}

async fn resolve_build(maxima_arc: &LockedMaxima, slug: &str) -> Result<ResolvedBuild> {
    let mut maxima = maxima_arc.lock().await;

    let offer_id = match maxima.mut_library().game_by_base_slug(slug).await? {
        Some(offer) => offer.offer_id().to_owned(),
        None => bail!("No owned game found for '{}'", slug),
    };

    let builds = maxima
        .content_manager()
        .service()
        .available_builds(&offer_id)
        .await?;

    let build = match builds.live_build() {
        Some(build) => build,
        None => bail!("Couldn't find a live build for '{}'", slug),
    };

    Ok(ResolvedBuild {
        offer_id,
        build_id: build.build_id().to_owned(),
        version: build.game_version().to_owned(),
    })
}

pub async fn install_info(maxima_arc: LockedMaxima, slug: &str) -> Result<()> {
    let build = resolve_build(&maxima_arc, slug).await?;

    let url = {
        let mut maxima = maxima_arc.lock().await;
        maxima
            .content_manager()
            .service()
            .download_url(&build.offer_id, Some(&build.build_id))
            .await?
    };

    // Only the archive's file table is read here; nothing is written to disk.
    let downloader =
        ZipDownloader::new(&build.offer_id, url.url(), std::env::temp_dir()).await?;
    let entries = downloader.manifest().entries();
    let download_size: i64 = entries.iter().map(|entry| *entry.compressed_size()).sum();
    let install_size: i64 = entries.iter().map(|entry| *entry.uncompressed_size()).sum();

    emit(json!({
        "event": "install_info",
        "slug": slug,
        "offer_id": build.offer_id,
        "build_id": build.build_id,
        "version": build.version,
        "download_size": download_size,
        "install_size": install_size,
        "files": entries.len(),
    }));
    Ok(())
}

pub async fn install(maxima_arc: LockedMaxima, slug: &str, path: PathBuf) -> Result<()> {
    if !path.is_absolute() {
        bail!("Path {:?} is not absolute", path);
    }

    let build = resolve_build(&maxima_arc, slug).await?;

    let game = QueuedGameBuilder::default()
        .offer_id(build.offer_id.clone())
        .build_id(build.build_id.clone())
        .path(path.clone())
        .build()?;

    {
        let mut maxima = maxima_arc.lock().await;
        maxima.content_manager().install_now(game).await?;
    }

    emit(json!({
        "event": "started",
        "slug": slug,
        "offer_id": build.offer_id,
        "build_id": build.build_id,
        "version": build.version,
        "path": path.to_string_lossy(),
    }));

    loop {
        let mut maxima = maxima_arc.lock().await;
        maxima.consume_pending_events();

        // Read the downloader before `update`, which drops it once it is done.
        let snapshot = maxima.content_manager().current().as_ref().map(|downloader| {
            (
                downloader.is_done(),
                downloader.has_ended(),
                downloader.bytes_downloaded(),
                downloader.bytes_total(),
                downloader.percentage_done(),
                downloader.failed_files(),
                downloader.error(),
            )
        });

        maxima.update().await;
        drop(maxima);

        let Some((done, ended, downloaded, total, percent, failed_files, error)) = snapshot else {
            break;
        };

        emit(json!({
            "event": "progress",
            "percent": (percent * 100.0).round() / 100.0,
            "downloaded": downloaded,
            "total": total,
        }));

        if done {
            break;
        }

        if ended {
            bail!(
                "{}",
                error.unwrap_or_else(|| format!(
                    "The install stopped early ({} file(s) failed)",
                    failed_files
                ))
            );
        }

        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    emit(json!({
        "event": "finished",
        "slug": slug,
        "offer_id": build.offer_id,
        "version": build.version,
        "path": path.to_string_lossy(),
    }));
    Ok(())
}
