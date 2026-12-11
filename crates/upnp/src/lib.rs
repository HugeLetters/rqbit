use anyhow::{Context, bail};
use bstr::BStr;
use futures::{StreamExt, TryFutureExt, stream::FuturesUnordered};
use librqbit_dualstack_sockets::{BindDevice, UdpSocket};
use network_interface::NetworkInterface;
use reqwest::Client;
use serde_derive::Deserialize;
use std::{
    collections::HashSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4},
    sync::Mutex,
    time::Duration,
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tracing::{Instrument, Span, debug, debug_span, trace, warn};
use url::Url;

const SERVICE_TYPE_WAN_IP_CONNECTION: &str = "urn:schemas-upnp-org:service:WANIPConnection:1";
const SSDP_MULTICAST_IP: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(239, 255, 255, 250), 1900));
pub const SSDP_SEARCH_WAN_IPCONNECTION_ST: &str = "urn:schemas-upnp-org:service:WANIPConnection:1";
/// How long a router gets to answer a request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
pub const SSDP_SEARCH_ROOT_ST: &str = "upnp:rootdevice";

pub fn make_ssdp_search_request(kind: &str) -> String {
    format!(
        "M-SEARCH * HTTP/1.1\r\n\
            Host: 239.255.255.250:1900\r\n\
            Man: \"ssdp:discover\"\r\n\
            MX: 3\r\n\
            ST: {kind}\r\n\
            \r\n"
    )
}

/// The address this machine talks to `router` from, as the OS routes it: of two on the router's
/// network, always the same one. Connecting a UDP socket sends nothing.
fn local_ip_to(router: SocketAddr) -> std::io::Result<IpAddr> {
    let any: IpAddr = match router {
        SocketAddr::V4(_) => Ipv4Addr::UNSPECIFIED.into(),
        SocketAddr::V6(_) => Ipv6Addr::UNSPECIFIED.into(),
    };
    let socket = std::net::UdpSocket::bind((any, 0))?;
    socket.connect(router)?;
    Ok(socket.local_addr()?.ip())
}

pub fn get_local_ip_relative_to(
    local_dest: SocketAddr,
    interfaces: &[NetworkInterface],
) -> anyhow::Result<IpAddr> {
    fn masked_v4(ip: Ipv4Addr, mask: Ipv4Addr) -> u32 {
        ip.to_bits() & mask.to_bits()
    }

    fn masked_v6(ip: Ipv6Addr, mask: Ipv6Addr) -> u128 {
        ip.to_bits() & mask.to_bits()
    }

    for i in interfaces {
        for addr in i.addr.iter() {
            match (local_dest, addr.ip(), addr.netmask()) {
                // We are connecting to ourselves, return itself.
                (l, a, _) if l.ip() == a => return Ok(addr.ip()),
                // IPv4 masks match.
                (SocketAddr::V4(l), IpAddr::V4(a), Some(IpAddr::V4(m)))
                    if masked_v4(*l.ip(), m) == masked_v4(a, m) =>
                {
                    return Ok(addr.ip());
                }
                // Return IPv6 link-local addresses when source is link-local address and there's a scope_id set.
                (SocketAddr::V6(l), IpAddr::V6(a), _)
                    if l.ip().is_unicast_link_local() && l.scope_id() > 0 =>
                {
                    if a.is_unicast_link_local() && l.scope_id() == i.index {
                        return Ok(addr.ip());
                    }
                }
                // If V6 masks match, return.
                (SocketAddr::V6(l), IpAddr::V6(a), Some(IpAddr::V6(m)))
                    if masked_v6(*l.ip(), m) == masked_v6(a, m) =>
                {
                    return Ok(addr.ip());
                }
                // For IPv6 fallback to returning a random (first encountered) IPv6 address.
                (SocketAddr::V6(_), IpAddr::V6(_), None) => return Ok(addr.ip()),
                _ => continue,
            }
        }
    }
    bail!("couldn't find a local ip address")
}

/// Asks the router to forward `port` to `local_ip`: whether it does.
async fn forward_port(
    control_url: Url,
    local_ip: IpAddr,
    port: u16,
    lease_duration: Duration,
) -> anyhow::Result<bool> {
    let request_body = format!(
        r#"
        <s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"
            s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">
            <s:Body>
                <u:AddPortMapping xmlns:u="{SERVICE_TYPE_WAN_IP_CONNECTION}">
                    <NewRemoteHost></NewRemoteHost>
                    <NewExternalPort>{port}</NewExternalPort>
                    <NewProtocol>TCP</NewProtocol>
                    <NewInternalPort>{port}</NewInternalPort>
                    <NewInternalClient>{local_ip}</NewInternalClient>
                    <NewEnabled>1</NewEnabled>
                    <NewPortMappingDescription>rust UPnP</NewPortMappingDescription>
                    <NewLeaseDuration>{}</NewLeaseDuration>
                </u:AddPortMapping>
            </s:Body>
        </s:Envelope>
    "#,
        lease_duration.as_secs()
    );

    let url = control_url;

    // Without a timeout, a request under way as the machine changes networks may never end, and its
    // port would never be forwarded again.
    let client = Client::builder().timeout(REQUEST_TIMEOUT).build()?;
    let response = client
        .post(url.clone())
        .header("Content-Type", "text/xml")
        .header(
            "SOAPAction",
            format!("\"{SERVICE_TYPE_WAN_IP_CONNECTION}#AddPortMapping\""),
        )
        .body(request_body)
        .send()
        .await
        .context("error sending")?;

    let status = response.status();

    let response_text = response
        .text()
        .await
        .context("error reading response text")?;

    trace!(status = %status, text=response_text, "AddPortMapping response");
    if status.is_success() {
        debug!(%local_ip, port, "successfully port forwarded");
    } else {
        warn!("failed port forwarding: {status}");
    }
    Ok(status.is_success())
}

/// The address the router says it has on the internet.
async fn external_ip(control_url: Url) -> anyhow::Result<IpAddr> {
    let body = format!(
        r#"
        <s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"
            s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">
            <s:Body>
                <u:GetExternalIPAddress xmlns:u="{SERVICE_TYPE_WAN_IP_CONNECTION}" />
            </s:Body>
        </s:Envelope>
    "#
    );
    let text = Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()?
        .post(control_url)
        .header("Content-Type", "text/xml")
        .header(
            "SOAPAction",
            format!("\"{SERVICE_TYPE_WAN_IP_CONNECTION}#GetExternalIPAddress\""),
        )
        .body(body)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let (_, rest) = text
        .split_once("<NewExternalIPAddress>")
        .context("no address in the answer")?;
    let (ip, _) = rest.split_once('<').context("no end to the address")?;
    Ok(ip.trim().parse()?)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct RootDesc {
    #[serde(rename = "device")]
    pub devices: Vec<Device>,
}

#[derive(Default, Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct DeviceList {
    #[serde(rename = "device")]
    pub devices: Vec<Device>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Device {
    #[serde(rename = "deviceType")]
    pub device_type: String,
    #[serde(rename = "friendlyName", default)]
    pub friendly_name: String,
    #[serde(rename = "serviceList", default)]
    pub service_list: ServiceList,
    #[serde(rename = "deviceList", default)]
    pub device_list: DeviceList,
}

impl Device {
    pub fn iter_services(
        &self,
        parent: Span,
    ) -> Box<dyn Iterator<Item = (tracing::Span, &Service)> + '_> {
        let self_span = self.span(parent);
        let services = self.service_list.services.iter().map({
            let self_span = self_span.clone();
            move |s| (s.span(self_span.clone()), s)
        });
        Box::new(services.chain(self.device_list.devices.iter().flat_map({
            let self_span = self_span.clone();
            move |d| d.iter_services(self_span.clone())
        })))
    }

    pub fn span(&self, parent: tracing::Span) -> tracing::Span {
        debug_span!(parent: parent, "device", device = self.name())
    }
}

impl Device {
    pub fn name(&self) -> &str {
        if self.friendly_name.is_empty() {
            return &self.device_type;
        }
        &self.friendly_name
    }
}

#[derive(Clone, Debug, Deserialize, Default, PartialEq, Eq)]
pub struct ServiceList {
    #[serde(rename = "service", default)]
    pub services: Vec<Service>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Service {
    #[serde(rename = "serviceType")]
    pub service_type: String,
    #[serde(rename = "controlURL")]
    pub control_url: String,
    #[serde(rename = "SCPDURL")]
    pub scpd_url: String,
    #[serde(rename = "eventSubURL", default)]
    pub event_sub_url: Option<String>,
}

impl Service {
    pub fn span(&self, parent: tracing::Span) -> tracing::Span {
        debug_span!(parent: parent, "service", url = self.control_url)
    }
}

#[derive(Debug)]
struct UpnpEndpoint {
    discover_response: UpnpDiscoverResponse,
    data: RootDesc,
}

impl UpnpEndpoint {
    fn location(&self) -> &Url {
        &self.discover_response.location
    }

    fn span(&self) -> tracing::Span {
        debug_span!("upnp_endpoint", location = %self.location())
    }

    fn iter_services(&self) -> impl Iterator<Item = (tracing::Span, &Service)> + '_ {
        let self_span = self.span();
        self.data
            .devices
            .iter()
            .flat_map(move |d| d.iter_services(self_span.clone()))
    }

    fn get_wan_ip_control_urls(&self) -> impl Iterator<Item = (tracing::Span, Url)> + '_ {
        self.iter_services()
            .filter(|(_, s)| s.service_type == SERVICE_TYPE_WAN_IP_CONNECTION)
            .map(|(span, s)| (span, self.discover_response.location.join(&s.control_url)))
            .filter_map(|(span, url)| match url {
                Ok(url) => Some((span, url)),
                Err(e) => {
                    debug!("bad control url: {e:#}");
                    None
                }
            })
    }
}

#[derive(Debug)]
pub struct UpnpDiscoverResponse {
    pub received_from: SocketAddr,
    pub location: Url,
}

pub async fn discover_services(location: Url) -> anyhow::Result<RootDesc> {
    let response = Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()?
        .get(location.clone())
        .send()
        .await
        .context("failed to send GET request")?
        .text()
        .await
        .context("failed to read response body")?;
    trace!("received from {location}: {response}");
    let root_desc: RootDesc = quick_xml::de::from_str(&response)
        .context("failed to parse response body as xml")
        .inspect_err(|e| {
            debug!("failed to parse this XML: {response}. Error: {e:#}");
        })?;
    Ok(root_desc)
}

pub fn parse_upnp_discover_response(
    buf: &[u8],
    received_from: SocketAddr,
) -> anyhow::Result<UpnpDiscoverResponse> {
    let mut headers = [httparse::EMPTY_HEADER; 16];
    let mut resp = httparse::Response::new(&mut headers);
    resp.parse(buf).context("error parsing response")?;

    trace!(?resp, "parsed SSDP response");
    match resp.code {
        Some(200) => {}
        other => anyhow::bail!("bad response code {other:?}, expected 200"),
    }
    let mut location = None;
    for header in resp.headers {
        match header.name {
            "location" | "LOCATION" | "Location" => {
                location = Some(
                    std::str::from_utf8(header.value).context("bad utf-8 in location header")?,
                )
            }
            _ => continue,
        }
    }
    let location = location.context("missing location header")?;
    let location =
        Url::parse(location).with_context(|| format!("failed parsing location {location}"))?;
    Ok(UpnpDiscoverResponse {
        location,
        received_from,
    })
}

pub async fn discover_once(
    tx: &UnboundedSender<UpnpDiscoverResponse>,
    kind: &str,
    timeout: Duration,
    bind_device: Option<&BindDevice>,
) -> anyhow::Result<()> {
    // TODO: do we need IPv6 support here? I can't test it, don't have the hardware for it (router / IPv6 provider).
    let socket = UdpSocket::bind_udp(
        (Ipv4Addr::UNSPECIFIED, 0).into(),
        librqbit_dualstack_sockets::BindOpts {
            device: bind_device,
            ..Default::default()
        },
    )?;

    let message = make_ssdp_search_request(kind);
    socket
        .send_to(message.as_bytes(), SSDP_MULTICAST_IP)
        .await
        .with_context(|| format!("failed to send SSDP search request to {SSDP_MULTICAST_IP}"))?;

    let mut buffer = [0; 2048];

    let timeout = tokio::time::sleep(timeout);
    let mut timed_out = false;
    tokio::pin!(timeout);

    let mut discovered = 0;

    while !timed_out {
        tokio::select! {
            _ = &mut timeout, if !timed_out => {
                timed_out = true;
            }
            Ok((len, addr)) = socket.recv_from(&mut buffer), if !timed_out => {
                let response = &buffer[..len];
                match parse_upnp_discover_response(response, addr) {
                    Ok(r) => {
                        tx.send(r)?;
                        discovered += 1;
                    },
                    Err(e) => warn!(response=?BStr::new(response), "failed to parse SSDP response: {e:#}"),
                };
            },
        }
    }

    debug!("discovered {discovered} endpoints");
    Ok(())
}

pub struct UpnpPortForwarderOptions {
    pub lease_duration: Duration,
    pub discover_interval: Duration,
    pub discover_timeout: Duration,
}

impl Default for UpnpPortForwarderOptions {
    fn default() -> Self {
        Self {
            discover_interval: Duration::from_secs(60),
            discover_timeout: Duration::from_secs(10),
            lease_duration: Duration::from_secs(60),
        }
    }
}

/// This machine's address on the network `router` is on.
type LocalIp = Box<dyn Fn(SocketAddr) -> anyhow::Result<IpAddr> + Send + Sync>;

pub struct UpnpPortForwarder {
    ports: Vec<u16>,
    opts: UpnpPortForwarderOptions,
    bind_device: Option<BindDevice>,
    local_ip: LocalIp,
    outcomes: Option<UnboundedSender<Outcome>>,
    /// The best a router answered since the last search ended, while `outcomes` are asked for.
    answered: Mutex<Option<Outcome>>,
}

/// What came of forwarding the ports since the last search for routers, told as each search ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The search couldn't be sent. [`ErrorKind::HostUnreachable`](std::io::ErrorKind) on macOS
    /// is its Local Network privacy (or no network at all).
    NotSent(std::io::ErrorKind),
    /// No router answered.
    NoAnswer,
    /// A router answered, and refused.
    Refused,
    /// A router forwards the ports; `external_ip` is the address it says it has on the internet.
    Forwarded { external_ip: Option<IpAddr> },
}

impl Outcome {
    /// How likely it lets peers in, best last.
    fn rank(&self) -> u8 {
        let private = |ip: &IpAddr| match ip {
            // A provider's own network is 100.64.0.0/10.
            IpAddr::V4(ip) => ip.is_private() || ip.to_bits() >> 22 == 0x64400000 >> 22,
            IpAddr::V6(_) => false,
        };
        match self {
            Outcome::NotSent(_) | Outcome::NoAnswer => 0,
            Outcome::Refused => 1,
            Outcome::Forwarded {
                external_ip: Some(ip),
            } if private(ip) => 2,
            Outcome::Forwarded { external_ip: None } => 3,
            Outcome::Forwarded { .. } => 4,
        }
    }
}

impl UpnpPortForwarder {
    pub fn new(
        ports: Vec<u16>,
        opts: Option<UpnpPortForwarderOptions>,
        bind_device: Option<BindDevice>,
    ) -> anyhow::Result<Self> {
        if ports.is_empty() {
            bail!("empty ports")
        }
        Ok(Self {
            ports,
            opts: opts.unwrap_or_default(),
            bind_device,
            local_ip: Box::new(|router| {
                local_ip_to(router)
                    .with_context(|| format!("can't determine local IP relative to {router}"))
            }),
            outcomes: None,
            answered: Mutex::new(None),
        })
    }

    /// Tells `outcomes` what came of each search.
    pub fn with_outcomes(self, outcomes: UnboundedSender<Outcome>) -> Self {
        Self {
            outcomes: Some(outcomes),
            ..self
        }
    }

    /// A router, or one of its connections, answered: kept unless another answered better.
    fn answered(&self, outcome: Outcome) {
        let mut best = self.answered.lock().unwrap();
        if best.is_none_or(|best| outcome.rank() >= best.rank()) {
            *best = Some(outcome);
        }
    }

    /// A search ended, with nothing sent if `error`.
    fn searched(&self, error: Option<&anyhow::Error>) {
        let Some(outcomes) = &self.outcomes else {
            return;
        };
        let answered = self.answered.lock().unwrap().take();
        let _ = outcomes.send(answered.unwrap_or_else(|| {
            match error {
                None => Outcome::NoAnswer,
                Some(e) => Outcome::NotSent(
                    e.downcast_ref::<std::io::Error>()
                        .map_or(std::io::ErrorKind::Other, std::io::Error::kind),
                ),
            }
        }));
    }

    async fn parse_endpoint(
        &self,
        discover_response: UpnpDiscoverResponse,
    ) -> anyhow::Result<UpnpEndpoint> {
        let services = discover_services(discover_response.location.clone()).await?;
        Ok(UpnpEndpoint {
            discover_response,
            data: services,
        })
    }

    async fn discover_once(
        &self,
        tx: &UnboundedSender<UpnpDiscoverResponse>,
    ) -> anyhow::Result<()> {
        discover_once(
            tx,
            SSDP_SEARCH_WAN_IPCONNECTION_ST,
            self.opts.discover_timeout,
            self.bind_device.as_ref(),
        )
        .await
    }

    async fn discovery(&self, tx: UnboundedSender<UpnpDiscoverResponse>) -> ! {
        let mut discover_interval = tokio::time::interval(self.opts.discover_interval);
        discover_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            discover_interval.tick().await;
            let searched = self.discover_once(&tx).await;
            if let Err(e) = &searched {
                warn!("failed to run SSDP/UPNP discovery: {e:#}");
            }
            self.searched(searched.as_ref().err());
        }
    }

    /// Forwards `port` on `router` again before each lease ends, to the address this machine has
    /// then: it may have changed since the last time.
    async fn manage_port(&self, control_url: Url, router: SocketAddr, port: u16) -> ! {
        let lease_duration = self.opts.lease_duration;
        let mut interval = tokio::time::interval(lease_duration / 2);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // The last address the router said it has on the internet: one answer lost changes nothing.
        let mut said = None;

        loop {
            interval.tick().await;
            let forwarded = match (self.local_ip)(router) {
                Ok(local_ip) => {
                    forward_port(control_url.clone(), local_ip, port, lease_duration).await
                }
                Err(e) => Err(e),
            };
            match forwarded {
                Ok(true) if self.outcomes.is_some() => {
                    match external_ip(control_url.clone()).await {
                        Ok(ip) => said = Some(ip),
                        Err(e) => debug!("the router doesn't say its address: {e:#}"),
                    }
                    self.answered(Outcome::Forwarded { external_ip: said });
                }
                Ok(true) => {}
                Ok(false) => self.answered(Outcome::Refused),
                Err(e) => warn!("failed to forward port: {e:#}"),
            }
        }
    }

    async fn manage_service(&self, control_url: Url, router: SocketAddr) -> anyhow::Result<()> {
        futures::future::join_all(self.ports.iter().cloned().map(|port| {
            self.manage_port(control_url.clone(), router, port)
                .instrument(debug_span!("manage_port", port = port))
        }))
        .await;
        Ok(())
    }

    pub async fn run_forever(self) -> ! {
        let (discover_tx, discover_rx) = unbounded_channel();
        tokio::select! {
            never = self.discovery(discover_tx) => never,
            never = self.forward(discover_rx) => never,
        }
    }

    /// Forwards the ports on every router that answers a search.
    async fn forward(&self, mut discovered: UnboundedReceiver<UpnpDiscoverResponse>) -> ! {
        let mut spawned_tasks = HashSet::<Url>::new();

        let mut endpoints = FuturesUnordered::new();
        let mut service_managers = FuturesUnordered::new();

        loop {
            tokio::select! {
                Some(r) = discovered.recv() => {
                    let location = r.location.clone();
                    endpoints.push(self.parse_endpoint(r).map_err(|e| {
                        debug!("error parsing endpoint: {e:#}");
                        e
                    }).instrument(debug_span!("parse endpoint", location=location.to_string())));
                },
                Some(Ok(endpoint)) = endpoints.next(), if !endpoints.is_empty() => {
                    for (span, control_url) in endpoint.get_wan_ip_control_urls() {
                        if spawned_tasks.contains(&control_url) {
                            debug!("already spawned for {}", control_url);
                            continue;
                        }
                        let router = endpoint.discover_response.received_from;
                        spawned_tasks.insert(control_url.clone());
                        service_managers.push(self.manage_service(control_url, router).instrument(span))
                    }
                },
                _ = service_managers.next(), if !service_managers.is_empty() => {

                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::{IpAddr, SocketAddr, TcpListener},
        sync::{
            Arc,
            atomic::{AtomicU8, Ordering},
        },
        time::Duration,
    };

    use quick_xml::de::from_str;
    use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

    use crate::{
        Device, DeviceList, Outcome, RootDesc, Service, ServiceList, UpnpDiscoverResponse,
        UpnpPortForwarder, UpnpPortForwarderOptions,
    };

    /// A pretend router on loopback: it answers a GET with its description and a POST with what
    /// `answer` says to the request's body (a status and a body). Where it is, and the bodies
    /// POSTed to it.
    fn router(
        answer: impl Fn(&str) -> (u16, String) + Send + 'static,
    ) -> (SocketAddr, UnboundedReceiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (posted, posts) = unbounded_channel();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut first = String::new();
                reader.read_line(&mut first).unwrap();
                let mut len = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if let Some(v) = line.to_lowercase().strip_prefix("content-length:") {
                        len = v.trim().parse().unwrap();
                    }
                    if line.trim().is_empty() {
                        break;
                    }
                }
                let mut body = vec![0; len];
                reader.read_exact(&mut body).unwrap();
                let body = String::from_utf8(body).unwrap();
                let (status, out) = if first.starts_with("GET") {
                    (200, include_str!("resources/test/devices-0.xml").to_owned())
                } else {
                    let answer = answer(&body);
                    let _ = posted.send(body);
                    answer
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{out}",
                    out.len()
                );
            }
        });
        (addr, posts)
    }

    /// A forwarder of port 4240 that tries again every 10 ms.
    fn forwarder() -> UpnpPortForwarder {
        let opts = UpnpPortForwarderOptions {
            lease_duration: Duration::from_millis(20),
            ..Default::default()
        };
        UpnpPortForwarder::new(vec![4240], Some(opts), None).unwrap()
    }

    /// The router at `addr` answers a search.
    fn found(tx: &UnboundedSender<UpnpDiscoverResponse>, addr: SocketAddr) {
        tx.send(UpnpDiscoverResponse {
            received_from: addr,
            location: format!("http://{addr}/desc.xml").parse().unwrap(),
        })
        .unwrap();
    }

    async fn next_mapped_to(posts: &mut UnboundedReceiver<String>, ip: IpAddr) {
        let wanted = format!("<NewInternalClient>{ip}</NewInternalClient>");
        let mapped = async { while !posts.recv().await.unwrap().contains(&wanted) {} };
        tokio::time::timeout(Duration::from_secs(10), mapped)
            .await
            .unwrap_or_else(|_| panic!("never mapped to {ip}"));
    }

    #[test]
    fn the_local_address_is_the_one_the_router_is_talked_to_from() {
        let loopback: IpAddr = [127, 0, 0, 1].into();
        assert_eq!(
            crate::local_ip_to((loopback, 1900).into()).unwrap(),
            loopback
        );
    }

    /// The outcome of a search that a router answering `answer` answers.
    async fn outcome(answer: impl Fn(&str) -> (u16, String) + Send + 'static) -> Outcome {
        let (addr, mut posts) = router(answer);
        let (outcomes, mut told) = unbounded_channel();
        let mut forwarder = forwarder().with_outcomes(outcomes);
        forwarder.local_ip = Box::new(|_| Ok([10, 0, 0, 5].into()));
        let (tx, rx) = unbounded_channel();
        found(&tx, addr);
        tokio::select! {
            _ = forwarder.forward(rx) => unreachable!(),
            outcome = async {
                // Asked to forward the port a second time: the first is over.
                next_mapped_to(&mut posts, [10, 0, 0, 5].into()).await;
                next_mapped_to(&mut posts, [10, 0, 0, 5].into()).await;
                forwarder.searched(None);
                told.recv().await.unwrap()
            } => outcome,
        }
    }

    #[tokio::test]
    async fn a_search_tells_what_a_router_answered() {
        let refuses = |_: &str| (500, String::new());
        assert_eq!(outcome(refuses).await, Outcome::Refused);

        let silent = |_: &str| (200, String::new());
        assert_eq!(
            outcome(silent).await,
            Outcome::Forwarded { external_ip: None }
        );

        let says = |body: &str| {
            let ip = "<u:X><NewExternalIPAddress>100.64.0.7</NewExternalIPAddress></u:X>";
            let asked = body.contains("GetExternalIPAddress");
            (200, if asked { ip.into() } else { String::new() })
        };
        let external_ip = Some([100, 64, 0, 7].into());
        assert_eq!(outcome(says).await, Outcome::Forwarded { external_ip });
    }

    #[tokio::test]
    async fn the_best_answer_is_told_whichever_came_last() {
        let (outcomes, mut told) = unbounded_channel();
        let forwarder = forwarder().with_outcomes(outcomes);
        let forwarded = |ip: Option<[u8; 4]>| Outcome::Forwarded {
            external_ip: ip.map(Into::into),
        };
        let worst_first = [
            Outcome::Refused,
            forwarded(Some([100, 127, 0, 1])),
            forwarded(None),
            forwarded(Some([100, 128, 0, 1])),
        ];
        for pair in worst_first.windows(2) {
            let best = pair[1];
            for order in [[pair[0], best], [best, pair[0]]] {
                order
                    .iter()
                    .for_each(|outcome| forwarder.answered(*outcome));
                forwarder.searched(None);
                assert_eq!(told.recv().await, Some(best), "{order:?}");
            }
        }
    }

    #[tokio::test]
    async fn a_search_nothing_answers_tells_so_or_why_it_was_not_sent() {
        use anyhow::Context;
        use std::io::ErrorKind;

        let (outcomes, mut told) = unbounded_channel();
        let forwarder = forwarder().with_outcomes(outcomes);
        forwarder.searched(None);
        assert_eq!(told.recv().await, Some(Outcome::NoAnswer));

        let error = Err::<(), _>(std::io::Error::from(ErrorKind::HostUnreachable))
            .context("failed to send")
            .unwrap_err();
        forwarder.searched(Some(&error));
        let blocked = Outcome::NotSent(ErrorKind::HostUnreachable);
        assert_eq!(told.recv().await, Some(blocked));
    }

    #[tokio::test]
    async fn a_new_local_address_is_the_one_mapped_from_then_on() {
        let (addr, mut posts) = router(|_| (200, String::new()));
        let mut forwarder = forwarder();
        let host = Arc::new(AtomicU8::new(5));
        let now = host.clone();
        forwarder.local_ip = Box::new(move |_| Ok([10, 0, 0, now.load(Ordering::SeqCst)].into()));
        let (tx, rx) = unbounded_channel();
        found(&tx, addr);
        tokio::select! {
            _ = forwarder.forward(rx) => {}
            _ = async {
                next_mapped_to(&mut posts, [10, 0, 0, 5].into()).await;
                host.store(6, Ordering::SeqCst);
                // The router answers the next search, as before.
                found(&tx, addr);
                next_mapped_to(&mut posts, [10, 0, 0, 6].into()).await;
            } => {}
        }
    }

    #[test]
    fn test_parse_root_desc() {
        let actual = from_str::<RootDesc>(include_str!("resources/test/devices-0.xml")).unwrap();
        let expected = RootDesc {
            devices: vec![Device {
                device_type: "urn:schemas-upnp-org:device:InternetGatewayDevice:1".into(),
                friendly_name: "ARRIS TG3492LG".into(),
                service_list: ServiceList {
                    services: vec![Service {
                        service_type: "urn:schemas-upnp-org:service:Layer3Forwarding:1".into(),
                        control_url: "/upnp/control/Layer3Forwarding".into(),
                        scpd_url: "/Layer3ForwardingSCPD.xml".into(),
                        event_sub_url: Some("/upnp/event/Layer3Forwarding".into()),
                    }],
                },
                device_list: DeviceList {
                    devices: vec![Device {
                        device_type: "urn:schemas-upnp-org:device:WANDevice:1".into(),
                        friendly_name: "WANDevice:1".into(),
                        service_list: ServiceList {
                            services: vec![Service {
                                service_type:
                                    "urn:schemas-upnp-org:service:WANCommonInterfaceConfig:1".into(),
                                control_url: "/upnp/control/WANCommonInterfaceConfig0".into(),
                                scpd_url: "/WANCommonInterfaceConfigSCPD.xml".into(),
                                event_sub_url: Some("/upnp/event/WANCommonInterfaceConfig0".into()),
                            }],
                        },
                        device_list: DeviceList {
                            devices: vec![Device {
                                device_type: "urn:schemas-upnp-org:device:WANConnectionDevice:1"
                                    .into(),
                                friendly_name: "WANConnectionDevice:1".into(),
                                service_list: ServiceList {
                                    services: vec![Service {
                                        service_type:
                                            "urn:schemas-upnp-org:service:WANIPConnection:1".into(),
                                        control_url: "/upnp/control/WANIPConnection0".into(),
                                        scpd_url: "/WANIPConnectionServiceSCPD.xml".into(),
                                        event_sub_url: Some("/upnp/event/WANIPConnection0".into()),
                                    }],
                                },
                                device_list: DeviceList { devices: vec![] },
                            }],
                        },
                    }],
                },
            }],
        };
        assert_eq!(actual, expected);
    }
}
