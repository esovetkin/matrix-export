use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
    process::{Command, Stdio},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use matrix_sdk::{
    Client, Error as SdkError,
    authentication::{
        AuthSession,
        matrix::MatrixSession,
        oauth::{
            ClientId, OAuthSession, UserSession,
            registration::{ApplicationType, ClientMetadata, Localized, OAuthGrantType},
        },
    },
    config::RequestConfig,
    ruma::{
        OwnedDeviceId, OwnedUserId, api::client::session::get_login_types::v3::LoginType,
        serde::Raw,
    },
    store::StateStoreDataKey,
};
use rustix::{
    fs::OFlags,
    termios::{LocalModes, OptionalActions, Termios, tcgetattr, tcsetattr},
};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, Interest, unix::AsyncFd},
    net::TcpListener,
};
use url::Url;
use zeroize::Zeroizing;

use crate::{
    Args,
    archive::{atomic_write, hash, open_lock, private_dir, try_lock},
    matrix,
};

const ATTACHMENT_LOCK_WAIT: Duration = Duration::from_secs(180);

#[derive(Deserialize, Serialize)]
#[serde(tag = "method", rename_all = "snake_case")]
enum SavedSession {
    Matrix {
        session: MatrixSession,
    },
    OAuth {
        client_id: String,
        user: UserSession,
    },
}

impl SavedSession {
    fn from_client(client: &Client) -> Result<Self> {
        match client
            .session()
            .context("client did not return a session")?
        {
            AuthSession::Matrix(session) => Ok(Self::Matrix { session }),
            AuthSession::OAuth(session) => Ok(Self::OAuth {
                client_id: session.client_id.to_string(),
                user: session.user,
            }),
            _ => bail!("unsupported SDK session type"),
        }
    }

    fn into_sdk(self) -> AuthSession {
        match self {
            Self::Matrix { session } => session.into(),
            Self::OAuth { client_id, user } => OAuthSession {
                client_id: ClientId::new(client_id),
                user,
            }
            .into(),
        }
    }
}

#[derive(Deserialize, Serialize)]
struct Credentials {
    homeserver: Url,
    store_id: uuid::Uuid,
    store_key: String,
    session: SavedSession,
}

#[derive(Clone)]
struct CredentialStore {
    profile: String,
    fallback: PathBuf,
    use_system_keyring: bool,
}

impl CredentialStore {
    fn load(&self) -> Result<Option<Credentials>> {
        match fs::read(&self.fallback) {
            Ok(data) => return Ok(Some(serde_json::from_slice(&Zeroizing::new(data))?)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        if !self.use_system_keyring {
            return Ok(None);
        }
        let result = self.secret_tool("lookup").output();
        match result {
            Ok(output) if output.status.success() && !output.stdout.is_empty() => Ok(Some(
                serde_json::from_slice(&Zeroizing::new(output.stdout))?,
            )),
            _ => Ok(None),
        }
    }

    fn secret_tool(&self, action: &str) -> Command {
        let mut command = Command::new("secret-tool");
        command.arg(action);
        if action == "store" {
            command.arg("--label=Matrix export session");
        }
        command
            .args(["application", "matrix-export", "profile", &self.profile])
            .stderr(Stdio::null());
        command
    }

    fn save(&self, credentials: &Credentials) -> Result<()> {
        let data = Zeroizing::new(serde_json::to_vec(credentials)?);
        let stored = self.use_system_keyring
            && self
                .secret_tool("store")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()
                .and_then(|mut child| {
                    let written = child.stdin.take().expect("piped stdin").write_all(&data);
                    let status = child.wait()?;
                    written?;
                    Ok(status.success())
                })
                .unwrap_or(false);
        if stored {
            match fs::remove_file(&self.fallback) {
                Ok(()) => File::open(
                    self.fallback
                        .parent()
                        .context("missing credential directory")?,
                )?
                .sync_all()?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            return Ok(());
        }
        atomic_write(&self.fallback, |file| Ok(file.write_all(&data)?))
    }
}

pub struct Auth {
    user: OwnedUserId,
    homeserver: Option<Url>,
    profile_dir: PathBuf,
    credentials: CredentialStore,
    non_interactive: bool,
    account_lock: File,
    #[cfg(test)]
    test_transport: Option<reqwest::Client>,
    #[cfg(test)]
    test_password: Option<String>,
}

impl Auth {
    pub fn open(args: &Args) -> Result<Self> {
        Self::open_at(args, Self::state_directory()?, true)
    }

    pub async fn open_for_attachment(args: &Args) -> Result<Self> {
        Self::prepare_at(args, Self::state_directory()?, true)?
            .wait_for_lock(ATTACHMENT_LOCK_WAIT)
            .await
    }

    fn state_directory() -> Result<PathBuf> {
        dirs::state_dir()
            .or_else(dirs::data_local_dir)
            .context("no local state directory is available")
    }

    pub(crate) fn open_at(args: &Args, state: PathBuf, use_system_keyring: bool) -> Result<Self> {
        let auth = Self::prepare_at(args, state, use_system_keyring)?;
        try_lock(&auth.account_lock)?;
        Ok(auth)
    }

    fn prepare_at(args: &Args, state: PathBuf, use_system_keyring: bool) -> Result<Self> {
        if let Some(url) = &args.homeserver {
            validate_homeserver(url)?;
        }
        let identity = format!(
            "{}\n{}",
            args.user,
            args.homeserver.as_ref().map_or("", Url::as_str)
        );
        let profile = hash(identity.as_bytes());
        let profile_dir = state.join("matrix-export").join(&profile);
        private_dir(&profile_dir)?;
        let output = args
            .output
            .canonicalize()
            .context("resolving archive directory")?;
        let canonical_profile = profile_dir.canonicalize()?;
        let state_root = canonical_profile
            .parent()
            .context("missing application state directory")?;
        ensure!(
            !state_root.starts_with(&output) && !output.starts_with(state_root),
            "archive and exporter authentication state must be outside each other"
        );
        let account_lock = open_lock(&profile_dir.join("account.lock"))?;
        let credentials = CredentialStore {
            profile,
            fallback: profile_dir.join("session.json"),
            use_system_keyring,
        };
        Ok(Self {
            user: args.user.clone(),
            homeserver: args.homeserver.clone(),
            profile_dir,
            credentials,
            non_interactive: args.non_interactive,
            account_lock,
            #[cfg(test)]
            test_transport: None,
            #[cfg(test)]
            test_password: None,
        })
    }

    async fn wait_for_lock(self, wait: Duration) -> Result<Self> {
        let contended = fs2::lock_contended_error().raw_os_error();
        tokio::time::timeout(wait, async {
            loop {
                match fs2::FileExt::try_lock_exclusive(&self.account_lock) {
                    Ok(()) => return Ok(self),
                    Err(error) if error.raw_os_error() == contended => {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(error) => return Err(error).context("locking the Matrix account profile"),
                }
            }
        })
        .await
        .context(
            "timed out waiting for this Matrix account's current sync or attachment download",
        )?
    }

    #[cfg(test)]
    pub(crate) fn mock_transport(&mut self, socket: &std::path::Path) -> Result<()> {
        self.test_transport = Some(reqwest::Client::builder().unix_socket(socket).build()?);
        self.test_password = Some("test-password".into());
        Ok(())
    }

    async fn build(
        &self,
        store_id: uuid::Uuid,
        store_key: &str,
        pinned: Option<&Url>,
        for_sync: bool,
    ) -> Result<Client> {
        if let Some(url) = pinned {
            validate_homeserver(url)?;
        }
        let store = self.profile_dir.join(store_id.to_string());
        private_dir(&store)?;
        let builder = Client::builder()
            .sqlite_store(store, Some(store_key))
            .request_config(
                RequestConfig::new()
                    .disable_retry()
                    .timeout(Duration::from_secs(45)),
            )
            .handle_refresh_tokens();
        let builder = match pinned.or(self.homeserver.as_ref()) {
            Some(url) => builder.homeserver_url(url.as_str()),
            None => builder.server_name(self.user.server_name()),
        };
        #[cfg(test)]
        let builder = match &self.test_transport {
            Some(transport) => builder.http_client(transport.clone()),
            None => builder,
        };
        let client = builder.build().await.map_err(|_| anyhow::anyhow!(
            "could not resolve the Matrix homeserver or open the SDK store; check the server, local permissions, and --homeserver override"
        ))?;
        validate_homeserver(&client.homeserver())?;
        if for_sync {
            // The archive owns the checkpoint. Clear the SDK's duplicate marker before
            // session activation loads it, so an unstaged response can be replayed.
            client
                .state_store()
                .remove_kv_data(StateStoreDataKey::SyncToken)
                .await
                .context("clearing the Matrix SDK sync token")?;
        }
        Ok(client)
    }

    pub async fn connect(&self) -> Result<Client> {
        self.connect_session(false, false).await
    }

    pub async fn connect_for_sync(&self, force_login: bool) -> Result<Client> {
        self.connect_session(force_login, true).await
    }

    async fn connect_session(&self, force_login: bool, for_sync: bool) -> Result<Client> {
        let credentials = self.credentials.clone();
        let saved = tokio::task::spawn_blocking(move || credentials.load())
            .await?
            .context("reading saved Matrix session")?;
        let mut previous = None;
        if let Some(saved) = saved {
            let session = saved.session.into_sdk();
            ensure!(
                session.meta().user_id == self.user,
                "saved session belongs to a different account"
            );
            let device = session.meta().device_id.clone();
            if !force_login {
                let client = self
                    .build(
                        saved.store_id,
                        &saved.store_key,
                        Some(&saved.homeserver),
                        for_sync,
                    )
                    .await?;
                client
                    .restore_session(session)
                    .await
                    .map_err(|_| anyhow::anyhow!("could not restore the saved Matrix session"))?;
                self.install_callbacks(&client, saved.store_id, &saved.store_key)?;
                match matrix::retry(|| async { client.whoami().await.map_err(SdkError::from) })
                    .await
                {
                    Ok(identity) => {
                        ensure!(
                            identity.user_id == self.user,
                            "saved session belongs to a different account"
                        );
                        if let Some(device) = identity.device_id {
                            ensure!(
                                client.device_id() == Some(&device),
                                "saved session belongs to a different device"
                            );
                        }
                        return Ok(client);
                    }
                    Err(error) if matrix::unknown_token(&error) => {}
                    Err(error) => bail!("checking saved session: {}", matrix::safe_error(&error)),
                }
            }
            previous = Some((
                saved.store_id,
                Zeroizing::new(saved.store_key),
                saved.homeserver,
                device,
            ));
        }
        ensure!(
            !self.non_interactive,
            "interactive Matrix login required; rerun without --non-interactive"
        );
        let (store_id, store_key, login_server, device) = match previous {
            Some((store_id, key, server, device)) => (store_id, key, Some(server), Some(device)),
            None => (
                uuid::Uuid::new_v4(),
                Zeroizing::new(hash(&rand::random::<[u8; 32]>())),
                None,
                None,
            ),
        };
        let client = self
            .build(store_id, &store_key, login_server.as_ref(), for_sync)
            .await?;
        self.login(&client, device.clone()).await?;
        if let Some(device) = device {
            ensure!(
                client.device_id() == Some(&device),
                "reauthentication returned a different Matrix device"
            );
        }
        ensure!(
            client.user_id() == Some(self.user.as_ref()),
            "login returned a different Matrix account"
        );
        self.install_callbacks(&client, store_id, &store_key)?;
        let store = self.credentials.clone();
        let saved = Credentials {
            homeserver: client.homeserver(),
            store_id,
            store_key: store_key.to_string(),
            session: SavedSession::from_client(&client)?,
        };
        tokio::task::spawn_blocking(move || store.save(&saved))
            .await?
            .context("saving Matrix session")?;
        Ok(client)
    }

    fn install_callbacks(
        &self,
        client: &Client,
        store_id: uuid::Uuid,
        store_key: &str,
    ) -> Result<()> {
        let reload = self.credentials.clone();
        let save = self.credentials.clone();
        let store_key = Zeroizing::new(store_key.to_owned());
        client.set_session_callbacks(
            Box::new(move |_| {
                let saved = reload.load()?.context("saved Matrix session is missing")?;
                ensure_callback_store(saved.store_id, store_id)?;
                let session = saved.session.into_sdk();
                Ok(match session {
                    AuthSession::Matrix(inner) => inner.tokens,
                    AuthSession::OAuth(inner) => inner.user.tokens,
                    _ => return Err(io::Error::other("unsupported session type").into()),
                })
            }),
            Box::new(move |client| {
                save.save(&Credentials {
                    homeserver: client.homeserver(),
                    store_id,
                    store_key: store_key.to_string(),
                    session: SavedSession::from_client(&client)?,
                })?;
                Ok(())
            }),
        )?;
        Ok(())
    }

    async fn login(&self, client: &Client, device: Option<OwnedDeviceId>) -> Result<()> {
        let oauth = client.oauth();
        if oauth.server_metadata().await.is_ok() {
            return login_oauth(client, device).await;
        }
        let auth = client.matrix_auth();
        let flows = auth
            .get_login_types()
            .await
            .map_err(SdkError::from)
            .map_err(|error| {
                anyhow::anyhow!("reading login flows: {}", matrix::safe_error(&error))
            })?
            .flows;
        if flows.iter().any(|flow| matches!(flow, LoginType::Sso(_))) {
            let request = auth
                .login_sso(|url| async move {
                    open_browser(&url);
                    Ok(())
                })
                .initial_device_display_name("Matrix export CLI")
                .request_refresh_token();
            let request = match &device {
                Some(device) => request.device_id(device.as_str()),
                None => request,
            };
            request
                .send()
                .await
                .map_err(|_| anyhow::anyhow!("Matrix browser login failed or was cancelled"))?;
        } else if flows
            .iter()
            .any(|flow| matches!(flow, LoginType::Password(_)))
        {
            let password = self.password().await?;
            let request = auth
                .login_username(self.user.as_str(), &password)
                .initial_device_display_name("Matrix export CLI")
                .request_refresh_token();
            let request = match &device {
                Some(device) => request.device_id(device.as_str()),
                None => request,
            };
            request
                .send()
                .await
                .map_err(|_| anyhow::anyhow!("Matrix password login failed"))?;
        } else {
            bail!("the homeserver offers no supported Matrix login method");
        }
        Ok(())
    }

    async fn password(&self) -> Result<Zeroizing<String>> {
        #[cfg(test)]
        if let Some(password) = &self.test_password {
            return Ok(Zeroizing::new(password.clone()));
        }
        secret_prompt("Matrix password: ").await
    }

    pub async fn recover(&self, client: &Client) -> Result<()> {
        if self.non_interactive {
            return Ok(());
        }
        let choice = tokio::task::spawn_blocking(|| {
            prompt("Encryption keys [Enter to use saved keys, b for backup, i for import]: ")
        })
        .await??;
        match choice.as_str() {
            "" => Ok(()),
            "b" => {
                let key = secret_prompt("Matrix recovery key: ").await?;
                client
                    .encryption()
                    .recovery()
                    .recover(&key)
                    .await
                    .map_err(|_| anyhow::anyhow!("could not unlock the existing key backup"))
            }
            "i" => {
                let path = PathBuf::from(
                    tokio::task::spawn_blocking(|| prompt("Path to exported room keys: "))
                        .await??,
                );
                let secret = secret_prompt("Room-key file passphrase: ").await?;
                import_keys(client, path, &secret).await
            }
            _ => bail!("invalid key recovery choice"),
        }
    }
}

pub async fn import_keys(client: &Client, path: PathBuf, secret: &str) -> Result<()> {
    client
        .encryption()
        .import_room_keys(path, secret)
        .await
        .map_err(|_| anyhow::anyhow!("could not import the room-key file"))?;
    Ok(())
}

fn ensure_callback_store(actual: uuid::Uuid, expected: uuid::Uuid) -> io::Result<()> {
    if actual == expected {
        Ok(())
    } else {
        Err(io::Error::other("saved Matrix device changed"))
    }
}

fn validate_homeserver(url: &Url) -> Result<()> {
    let local = matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "localhost"));
    ensure!(
        url.scheme() == "https" || (local && url.scheme() == "http"),
        "homeserver must use HTTPS (HTTP is allowed for loopback)"
    );
    ensure!(
        url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "invalid homeserver URL"
    );
    Ok(())
}

struct HiddenTerminal {
    terminal: AsyncFd<File>,
    original: Termios,
}

impl HiddenTerminal {
    fn open() -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(OFlags::NONBLOCK.bits() as i32)
            .open("/dev/tty")
            .context("sign-in requires an interactive terminal")?;
        let terminal = AsyncFd::new(file)?;
        let original = tcgetattr(terminal.get_ref())?;
        let mut hidden = original.clone();
        hidden.local_modes.remove(LocalModes::ECHO);
        hidden.local_modes.insert(LocalModes::ECHONL);
        tcsetattr(terminal.get_ref(), OptionalActions::Now, &hidden)?;
        Ok(Self { terminal, original })
    }
}

impl Drop for HiddenTerminal {
    fn drop(&mut self) {
        let _ = tcsetattr(
            self.terminal.get_ref(),
            OptionalActions::Now,
            &self.original,
        );
    }
}

async fn secret_prompt(message: &str) -> Result<Zeroizing<String>> {
    let hidden = HiddenTerminal::open()?;
    eprint!("{message}");
    io::stderr().flush()?;
    let mut line = Zeroizing::new(Vec::new());
    let mut buffer = Zeroizing::new([0; 256]);
    loop {
        let count = hidden
            .terminal
            .async_io(Interest::READABLE, |mut file| file.read(&mut *buffer))
            .await?;
        if count == 0 {
            bail!("terminal input closed");
        }
        let bytes = &buffer[..count];
        if let Some(end) = bytes
            .iter()
            .position(|byte| *byte == b'\n' || *byte == b'\r')
        {
            line.extend_from_slice(&bytes[..end]);
            return Ok(Zeroizing::new(std::str::from_utf8(&line)?.to_owned()));
        }
        line.extend_from_slice(bytes);
        ensure!(line.len() <= 16 * 1024, "terminal input too long");
    }
}

fn prompt(message: &str) -> Result<String> {
    eprint!("{message}");
    io::stderr().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    Ok(line.trim().to_owned())
}

fn open_browser(url: &str) {
    eprintln!("Complete sign-in in your browser. If it did not open, use:\n{url}");
    if let Ok(mut child) = Command::new("xdg-open")
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    {
        std::thread::spawn(move || {
            let _ = child.wait();
        });
    }
}

async fn login_oauth(client: &Client, device: Option<OwnedDeviceId>) -> Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let redirect = Url::parse(&format!("http://{}/callback", listener.local_addr()?))?;
    let homepage = client.homeserver();
    let mut metadata = ClientMetadata::new(
        ApplicationType::Native,
        vec![OAuthGrantType::AuthorizationCode {
            redirect_uris: vec![redirect.clone()],
        }],
        Localized::new(homepage, []),
    );
    metadata.client_name = Some(Localized::new("Matrix export CLI".to_owned(), []));
    let raw = Raw::new(&metadata)?;
    let oauth = client.oauth();
    let request = oauth
        .login(redirect.clone(), device, Some(raw.into()), None)
        .build()
        .await
        .map_err(|_| {
            anyhow::anyhow!("the Matrix OAuth server could not register or authorize this CLI")
        })?;
    open_browser(request.url.as_str());
    let query = tokio::time::timeout(
        Duration::from_secs(300),
        read_oauth_redirect(&listener, &redirect),
    )
    .await;
    let query = match query {
        Ok(Ok(result)) => result,
        _ => {
            oauth.abort_login(&request.state).await;
            bail!("Matrix OAuth callback did not arrive");
        }
    };
    let result = oauth.finish_login(query.into()).await;
    if result.is_err() {
        oauth.abort_login(&request.state).await;
        bail!("Matrix OAuth login failed or was cancelled");
    }
    Ok(())
}

async fn read_oauth_redirect(listener: &TcpListener, origin: &Url) -> Result<Url> {
    loop {
        let (mut socket, _) = listener.accept().await?;
        let mut request = [0; 8192];
        let read = tokio::time::timeout(Duration::from_secs(5), async {
            let mut offset = 0;
            while offset < request.len() {
                let count = socket.read(&mut request[offset..]).await?;
                if count == 0 {
                    break;
                }
                offset += count;
                if request[..offset].windows(2).any(|pair| pair == b"\r\n") {
                    break;
                }
            }
            io::Result::Ok(offset)
        })
        .await;
        let Ok(Ok(count)) = read else { continue };
        let target = std::str::from_utf8(&request[..count])
            .ok()
            .and_then(|text| text.lines().next())
            .and_then(|line| line.strip_prefix("GET "))
            .and_then(|line| line.split(' ').next());
        let Some(target) = target.filter(|path| path.starts_with("/callback?")) else {
            continue;
        };
        let url = origin.join(target)?;
        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\nReturn to the terminal to see the Matrix login result.").await?;
        return Ok(url);
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use matrix_sdk::authentication::matrix::MatrixSession;
    use matrix_sdk::store::StateStoreDataValue;
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn attachment_waits_for_profile_and_times_out_if_it_stays_busy() {
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("archive");
        private_dir(&output).unwrap();
        let args = Args {
            user: "@alice:example.test".try_into().unwrap(),
            output,
            homeserver: Some("https://example.test/".parse().unwrap()),
            non_interactive: true,
            recover_keys: false,
            full: false,
        };
        let state = directory.path().join("state");
        let held = Auth::open_at(&args, state.clone(), false).unwrap();
        let waiting = || Auth::prepare_at(&args, state.clone(), false).unwrap();

        let error = waiting()
            .wait_for_lock(Duration::from_millis(20))
            .await
            .err()
            .expect("attachment should time out while the profile stays busy");
        assert!(error.to_string().contains("timed out waiting"));
        assert!(Auth::open_at(&args, state.clone(), false).is_err());

        let queued = waiting().wait_for_lock(Duration::from_secs(2));
        tokio::pin!(queued);
        tokio::select! {
            _ = &mut queued => panic!("attachment ran while the profile was still locked"),
            () = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
        drop(held);
        let acquired = queued.await.unwrap();
        assert!(Auth::open_at(&args, state.clone(), false).is_err());
        drop(acquired);
        assert!(Auth::open_at(&args, state, false).is_ok());
    }

    #[tokio::test]
    async fn missing_session_is_fatal_in_noninteractive_mode_without_network() {
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("archive");
        private_dir(&output).unwrap();
        let args = Args {
            user: "@alice:example.test".try_into().unwrap(),
            output,
            homeserver: Some("https://example.test/".parse().unwrap()),
            non_interactive: true,
            recover_keys: false,
            full: false,
        };
        let auth = Auth::open_at(&args, directory.path().join("state"), false).unwrap();
        let error = auth.connect().await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("interactive Matrix login required")
        );
    }

    #[tokio::test]
    async fn export_session_discards_the_saved_sdk_sync_marker() {
        let directory = tempfile::tempdir().unwrap();
        let args = Args {
            user: "@alice:example.test".try_into().unwrap(),
            output: directory.path().join("archive"),
            homeserver: Some("https://example.test/".parse().unwrap()),
            non_interactive: true,
            recover_keys: false,
            full: false,
        };
        private_dir(&args.output).unwrap();
        let auth = Auth::open_at(&args, directory.path().join("state"), false).unwrap();
        let store_id = uuid::Uuid::new_v4();
        let build = |for_sync| auth.build(store_id, "fixture-key", None, for_sync);
        let marker = StateStoreDataKey::SyncToken;
        let client = build(false).await.unwrap();
        client
            .state_store()
            .set_kv_data(marker, StateStoreDataValue::SyncToken("redaction".into()))
            .await
            .unwrap();
        drop(client);

        let client = build(false).await.unwrap();
        let saved = client.state_store().get_kv_data(marker).await.unwrap();
        assert!(
            matches!(saved, Some(StateStoreDataValue::SyncToken(token)) if token == "redaction")
        );
        drop(client);

        let client = build(true).await.unwrap();
        assert!(
            client
                .state_store()
                .get_kv_data(marker)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn session_and_crypto_passphrase_stay_in_private_application_state() {
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("archive");
        private_dir(&output).unwrap();
        let args = Args {
            user: "@alice:example.test".try_into().unwrap(),
            output: output.clone(),
            homeserver: Some("https://example.test/".parse().unwrap()),
            non_interactive: true,
            recover_keys: false,
            full: false,
        };
        let auth = Auth::open_at(&args, directory.path().join("state"), false).unwrap();
        let store_id = uuid::Uuid::new_v4();
        let session: MatrixSession = serde_json::from_value(json!({
            "user_id": args.user, "device_id": "SYNTHETIC",
            "access_token": "fixture-token", "refresh_token": "fixture-refresh",
        }))
        .unwrap();
        let credentials = Credentials {
            homeserver: args.homeserver.unwrap(),
            store_id,
            store_key: "fixture-store-passphrase".into(),
            session: SavedSession::Matrix { session },
        };
        auth.credentials.save(&credentials).unwrap();
        assert_eq!(auth.credentials.load().unwrap().unwrap().store_id, store_id);
        assert_eq!(
            fs::metadata(&auth.credentials.fallback)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert!(!auth.credentials.fallback.starts_with(&output));
        assert!(fs::read_dir(&output).unwrap().next().is_none());
    }
}
