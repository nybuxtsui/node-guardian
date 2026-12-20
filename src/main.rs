use anyhow::Result;
use futures::future::join_all;
use std::fmt;
use std::ops::Add;
use std::time::Duration;
use tokio::time::{Instant, sleep};
use tracing::{error, info, instrument, warn};
use tracing_subscriber::EnvFilter;
use clap::Parser;
use tokio::task::JoinHandle;

#[derive(Parser, Debug, Clone)]
#[command(author, version, about)]
struct Config {
    /// 服务器地址
    #[arg(short = 'A', long, env = "SERVER_ADDR")]
    server_addr: String,

    /// 服务器密钥
    #[arg(short = 'K', long, env = "SERVER_KEY")]
    server_key: String,
}

const DEAD_RETRY_COUNT: i64 = 3;
const SLOW_RETRY_COUNT: i64 = 18;
const HISTORY_LIFETIME: f64 = 9.;
const BEST_THRESHOLD: i64 = 400;
const GOOD_THRESHOLD: i64 = 600;
const BAD_THRESHOLD: i64 = 2000;

const TEST_GOOD_DELAY: Duration = Duration::from_secs(30);
const TEST_BAD_DELAY: Duration = Duration::from_secs(10);
const RESET_DELAY: Duration = Duration::from_hours(2);


fn spawn_selector(config: Config, group: &str, order: &[&str]) -> JoinHandle<()> {
    let group = group.to_string();
    let order = order.iter().map(|x| x.to_string()).collect();
    tokio::spawn(async move {
        let mut selector = Selector::new(
            group,
            order,
            background::SingBox {
                server: background::Server {
                    server: config.server_addr,
                    key: config.server_key,
                },
            },
        );
        loop {
            selector.run().await;

            let now = Instant::now();
            let duration = selector
                .test_timer
                .min(selector.reset_timer)
                .saturating_duration_since(now)
                .as_secs()
                .max(1)
                + fastrand::u64(0..3);

            info!("休眠: {}秒", duration);
            sleep(Duration::from_secs(duration)).await;
        }
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::fmt()
        .with_target(false)
        .with_env_filter(EnvFilter::new("node_guardian=info,info"))
        .init();

    let config = Config::parse();

    let handlers = [
        spawn_selector(config.clone(), "普通节点", &["VPS", "日本高速", "新加坡高速", "美国高速"]),
        spawn_selector(config.clone(), "优质节点", &["Japan", "Singapore", "United States", "Taiwan"]),
    ];

    join_all(handlers).await;
    Ok(())
}

struct Selector<T: background::Background> {
    group: String,
    order: Vec<String>,

    // 重试次数
    retry_count: i64,
    // 连续dead次数
    dead_count: i64,
    // 下次测试时间
    test_timer: Instant,
    // 下次重新搜索时间
    reset_timer: Instant,
    server: T,
}

impl<T: background::Background> Selector<T> {
    fn new(group: String, order: Vec<String>, vpn: T) -> Self {
        Selector {
            group,
            order,

            retry_count: 0,
            dead_count: 0,
            test_timer: Instant::now(),
            reset_timer: Instant::now(),
            server: vpn,
        }
    }
    #[instrument(level="info", name="检测", skip_all, fields(group_name=%self.group))]
    async fn run(&mut self) {
        let now = Instant::now();

        if now >= self.reset_timer {
            info!("reset");
            self.scan().await;
        } else if now >= self.test_timer {
            let duration = self.reset_timer.saturating_duration_since(now).as_secs();
            info!("test: next reset to: {}", duration);
            self.test().await;
        }
    }

    async fn test(&mut self) {
        match self.server.get_current_node(&self.group).await {
            Ok(current_node) => {
                let quality = self.get_node_quality(&current_node).await;
                match quality {
                    Quality::Best | Quality::Good => {
                        info!("节点正常: {} => {}", current_node, quality);
                        self.retry_count = 0;
                        self.dead_count = 0;
                        self.test_timer = Instant::now() + TEST_GOOD_DELAY;
                    }
                    Quality::Bad => {
                        if self.retry_count >= SLOW_RETRY_COUNT {
                            warn!("节点缓慢，已重试多次，重新扫描: {}", current_node);
                            self.scan().await;
                        } else {
                            warn!(
                                "节点缓慢，10秒后重试: {} => {}, retry={}",
                                current_node, quality, self.retry_count
                            );
                            self.test_timer = Instant::now() + TEST_BAD_DELAY;
                            self.retry_count += 1;
                            self.dead_count = 0;
                        }
                    }
                    Quality::Dead => {
                        if self.dead_count >= DEAD_RETRY_COUNT {
                            warn!("节点失联，已重试多次，重新扫描: {}", current_node);
                            self.scan().await;
                        } else {
                            warn!(
                                "节点出错，10秒后重试: {} => {}, retry={}",
                                current_node, quality, self.dead_count
                            );
                            self.test_timer = Instant::now() + TEST_BAD_DELAY;
                            self.retry_count += 1;
                            self.dead_count += 1;
                        }
                    }
                }
            }
            Err(err) => {
                error!("获取当前节点出错: {}", err);
                self.test_timer = Instant::now() + Duration::from_secs(10);
            }
        }
    }

    fn after_scan(&mut self, ok: bool) {
        self.test_timer = Instant::now() + if ok { TEST_GOOD_DELAY } else { TEST_BAD_DELAY };
        self.reset_timer = Instant::now().add(RESET_DELAY);
        self.retry_count = 0;
        self.dead_count = 0;
    }

    #[instrument(level = "info", name = "扫描", skip_all)]
    async fn scan(&mut self) {
        let mut good_count = 0;
        let mut all_nodes = self.server.get_group_nodes(&self.group).await;
        if all_nodes.is_empty() {
            self.after_scan(false);
            return;
        }

        all_nodes.sort_by_cached_key(|s| {
            self.order
                .iter()
                .position(|key| s.contains(key))
                .unwrap_or(self.order.len())
        });

        let mut prime = (Quality::Dead, String::new());
        for item in all_nodes.iter() {
            let result = self.get_node_quality(item).await;
            info!("节点质量: {} => {}", item, result);
            if result < prime.0 {
                prime = (result, item.clone());
            }
            if prime.0 == Quality::Best {
                break;
            }
            if prime.0 == Quality::Good {
                good_count += 1;
                if good_count > 10 {
                    info!("太多good，放弃扫描");
                    break;
                }
            }
        }

        if prime.0 == Quality::Dead {
            error!("所有节点都不可用");
            self.after_scan(false);
        } else {
            let result = self.server.switch(&self.group, &prime.1).await;
            if result.is_err() {
                error!("切换节点出错：{}", result.unwrap_err());
                self.after_scan(false);
            } else {
                self.after_scan(true);
            }
        }
    }

    fn delay_to_quality(delay: i64) -> Quality {
        if delay <= BEST_THRESHOLD {
            Quality::Best
        } else if delay <= GOOD_THRESHOLD {
            Quality::Good
        } else if delay <= BAD_THRESHOLD {
            Quality::Bad
        } else {
            Quality::Dead
        }
    }

    async fn get_history_delay(&self, node: &str) -> Option<i64> {
        match self.server.get_all_nodes().await {
            Ok(v) => v.proxies.get(node).and_then(|p| p.get_delay()),
            Err(err) => {
                error!("获取全部节点失败: {}", err);
                None
            }
        }
    }

    async fn get_node_quality(&mut self, node: &str) -> Quality {
        match self.get_history_delay(node).await {
            Some(delay) => {
                info!("从缓存获取节点延迟: {} => {}", node, delay);
                Self::delay_to_quality(delay)
            }
            None => match self.server.get_node_delay(node).await {
                Ok(delay) => {
                    info!("获取节点延迟: {} => {}", node, delay);
                    Self::delay_to_quality(delay)
                }
                Err(err) => {
                    error!("获取节点延迟失败: {} {}", err, node);
                    Quality::Dead
                }
            },
        }
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Clone)]
enum Quality {
    Best,
    Good,
    Bad,
    Dead,
}

impl fmt::Display for Quality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Quality::Best => write!(f, "Best"),
            Quality::Good => write!(f, "Good"),
            Quality::Bad => write!(f, "Bad"),
            Quality::Dead => write!(f, "Dead"),
        }
    }
}

mod background {
    use crate::HISTORY_LIFETIME;
    use anyhow::anyhow;
    use chrono::{DateTime, Local};
    use reqwest::{Client, Response, Url};
    use serde::Deserialize;
    use serde_json::{Value, json};
    use std::collections::{HashMap, HashSet};
    use std::sync::{LazyLock, OnceLock};
    use std::time::Duration;
    use regex::Regex;
    use tracing::{error, info, instrument};
    use urlencoding::encode;

    pub static HTTP_CLIENT: LazyLock<Client> = LazyLock::new(|| {
        Client::builder()
            .tcp_keepalive(Duration::from_secs(60))
            .pool_idle_timeout(Duration::from_secs(300))
            .pool_max_idle_per_host(10)
            .timeout(Duration::from_secs(10))
            .build()
            .expect("Failed to create HTTP client")
    });

    #[derive(Deserialize, Debug)]
    pub struct AllNodes {
        pub proxies: HashMap<String, ProxyItem>,
    }

    #[derive(Deserialize, Debug)]
    pub struct ProxyItem {
        pub now: Option<String>,
        #[serde(default)]
        pub all: Vec<String>,
        #[serde(default)]
        history: Vec<History>,
    }

    impl ProxyItem {
        pub fn get_delay(&self) -> Option<i64> {
            match self.history.first() {
                Some(h) => h.get_delay(),
                None => None,
            }
        }
    }

    #[derive(Deserialize, Debug)]
    pub struct History {
        time: String,
        delay: i64,
    }

    impl History {
        pub fn get_delay(&self) -> Option<i64> {
            match DateTime::parse_from_rfc3339(&self.time) {
                Ok(t) => {
                    let now = Local::now();
                    let diff = now.signed_duration_since(t);
                    if diff.as_seconds_f64().abs() < HISTORY_LIFETIME {
                        Some(self.delay)
                    } else {
                        None
                    }
                }
                Err(e) => {
                    error!("时间格式解析错误: {} {}", self.time, e);
                    None
                }
            }
        }
    }

    pub trait Background {
        fn get_server(&self) -> &Server;
        fn gen_check_delay_url(node: &str) -> anyhow::Result<String>;

        async fn get_node_delay(&self, node: &str) -> anyhow::Result<i64> {
            let url = Self::gen_check_delay_url(node)?;
            match self.get_server().get(&url).await {
                Ok(json) => {
                    let v = json
                        .get("delay")
                        .and_then(|val| val.as_i64())
                        .unwrap_or(999999);
                    Ok(v)
                }
                Err(err) => Err(anyhow!("获取节点延时出错: {} {}", node, err)),
            }
        }

        #[instrument(level = "info", name = "切换", skip_all)]
        async fn switch(&mut self, group: &str, node: &str) -> anyhow::Result<()> {
            let current_node = self.get_current_node(group).await?;
            if current_node == node {
                info!("切换节点: {} 无变化", node);
                return Ok(());
            }

            let url = format!("/proxies/{}", encode(group));
            self.get_server()
                .put(&url, &json!({"name": node}))
                .await?;
            info!("切换节点: {}", node);
            Ok(())
        }

        async fn get_all_nodes(&self) -> anyhow::Result<AllNodes> {
            let response = self.get_server().get("/proxies").await?;
            let all_nodes = serde_json::from_value(response)?;
            Ok(all_nodes)
        }

        async fn get_current_node(&self, name: &str) -> anyhow::Result<String> {
            let all_nodes = self.get_all_nodes().await?;
            let mut node = all_nodes
                .proxies
                .get(name)
                .ok_or_else(|| anyhow!("没有找到分组数据: {}", name))?;

            let mut current = name.to_string();
            let mut visited = HashSet::new();
            loop {
                if !visited.insert(current.clone()) {
                    anyhow::bail!("代理配置出现循环引用: {}", current);
                }

                let now = node.now.clone();
                match now {
                    None => return Ok(current),
                    Some(next) => {
                        current = next;
                        node = all_nodes
                            .proxies
                            .get(&current)
                            .ok_or_else(|| anyhow!("没有找到代理: {}", current))?;
                    }
                }
            }
        }

        async fn get_group_nodes(&self, group: &str) -> Vec<String> {
            let all_nodes = match self.get_all_nodes().await {
                Ok(v) => v,
                Err(e) => {
                    error!("获取所有节点出错: {}", e);
                    return vec![];
                }
            };
            match all_nodes.proxies.get(group) {
                None => {
                    error!("节点名称不存在: {}", group);
                    vec![]
                }
                Some(v) => v.all.clone(),
            }
        }
    }

    #[derive(Clone)]
    pub struct Server {
        pub server: String,
        pub key: String,
    }

    impl Server {
        async fn get(&self, path: &str) -> anyhow::Result<Value> {
            let base = Url::parse(&format!("{}://{}", "http", self.server))?;
            let url = base.join(path)?;

            let resp = HTTP_CLIENT.get(url).bearer_auth(&self.key).send().await?;

            let resp = Self::check_http_response(resp).await?;
            let value = resp.json::<Value>().await?;
            Ok(value)
        }

        async fn put(&self, path: &str, body: &Value) -> anyhow::Result<()> {
            let base = Url::parse(&format!("{}://{}", "http", self.server))?;
            let url = base.join(path)?;

            let resp = HTTP_CLIENT
                .put(url)
                .bearer_auth(&self.key)
                .json(body)
                .send()
                .await?;
            Self::check_http_response(resp).await?;
            Ok(())
        }

        async fn check_http_response(resp: Response) -> anyhow::Result<Response> {
            if !resp.status().is_success() {
                let status = resp.status();
                let body = resp.text().await?;
                anyhow::bail!("HTTP {}: {}", status, body);
            }
            Ok(resp)
        }
    }

    pub struct SingBox {
        pub server: Server,
    }

    #[allow(dead_code)]
    pub struct Clash {
        pub server: Server,
    }

    impl Background for Clash {
        fn get_server(&self) -> &Server { &self.server }
        fn gen_check_delay_url(node: &str) -> anyhow::Result<String> {
            const CHECK_PARAMS: &str =
                "url=https:%2F%2Fwww.gstatic.com%2Fgenerate_204&timeout=5000";
            let encoded_target = encode(node);

            fn get_bracket_regex() -> &'static Regex {
                static RE: OnceLock<Regex> = OnceLock::new();
                RE.get_or_init(|| Regex::new(r"^\[(.*?)]").unwrap())
            }
            let caps = get_bracket_regex()
                .captures(node)
                .ok_or_else(|| anyhow!("节点名称错误: {}", node))?;
            let group = caps
                .get(1)
                .ok_or_else(|| anyhow!("节点名称错误: {}", node))?
                .as_str();
            Ok(format!(
                "/providers/proxies/{}/{}/healthcheck?{}",
                group, encoded_target, CHECK_PARAMS
            ))
        }
    }

    impl Background for SingBox {
        fn get_server(&self) -> &Server { &self.server }

        fn gen_check_delay_url(node: &str) -> anyhow::Result<String> {
            const CHECK_PARAMS: &str =
                "url=https:%2F%2Fwww.gstatic.com%2Fgenerate_204&timeout=5000";
            let encoded_target = encode(node);
            Ok(format!("/proxies/{}/delay?{}", encoded_target, CHECK_PARAMS))
        }
    }
}
