use serde::Deserialize;
use serde::Serialize;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

#[derive(Default, Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct LimitsConfig {
    pub upload_bps: Option<NonZeroU32>,
    pub download_bps: Option<NonZeroU32>,
}

/// A bucket's capacity: what its limit lets through in this long.
const BURST: Duration = Duration::from_secs(1);

/// A token bucket, its tokens counted as time: a byte costs 1/bps of a second.
struct Bucket {
    bps: NonZeroU32,
    state: parking_lot::Mutex<State>,
    /// Held by the one whose turn it is while it waits for tokens, which queues the others: one
    /// timer runs, however many wait.
    turn: tokio::sync::Mutex<()>,
}

struct State {
    /// When the bucket is full again.
    full_at: Instant,
    /// How many wait, for tokens or their turn. Others queue behind them.
    waiting: usize,
}

impl State {
    /// How long until the bucket holds the tokens. For more than a full one, until it's full:
    /// paying leaves it in debt.
    fn wait(&self, cost: Duration) -> Duration {
        let missing = self.full_at.saturating_duration_since(Instant::now());
        (missing + cost.min(BURST)).saturating_sub(BURST)
    }

    fn pay(&mut self, cost: Duration) {
        self.full_at = self.full_at.max(Instant::now()) + cost;
    }
}

impl Bucket {
    fn new(bps: NonZeroU32) -> Self {
        Self {
            bps,
            state: parking_lot::Mutex::new(State {
                full_at: Instant::now(),
                waiting: 0,
            }),
            turn: Default::default(),
        }
    }

    fn cost(&self, size: NonZeroU32) -> Duration {
        Duration::from_nanos(u64::from(size.get()) * 1_000_000_000 / u64::from(self.bps.get()))
    }

    /// Takes the tokens if they're there and nobody waits for them.
    fn try_take(&self, size: NonZeroU32) -> bool {
        let cost = self.cost(size);
        let mut state = self.state.lock();
        let takes = state.waiting == 0 && state.wait(cost).is_zero();
        if takes {
            state.pay(cost);
        }
        takes
    }

    /// Takes nothing if dropped before it completes.
    async fn take(&self, size: NonZeroU32) {
        let cost = self.cost(size);
        let _waiting = Waiting::new(&self.state);
        let _turn = self.turn.lock().await;
        let wait = self.state.lock().wait(cost);
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
        self.state.lock().pay(cost);
    }
}

/// Counted in [`State::waiting`] until dropped.
struct Waiting<'a>(&'a parking_lot::Mutex<State>);

impl<'a> Waiting<'a> {
    fn new(state: &'a parking_lot::Mutex<State>) -> Self {
        state.lock().waiting += 1;
        Self(state)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.lock().waiting -= 1;
    }
}

struct Limit {
    bucket: watch::Sender<Option<Arc<Bucket>>>,
}

impl Limit {
    fn new(bps: Option<NonZeroU32>) -> Self {
        Self {
            bucket: watch::Sender::new(Self::new_inner(bps)),
        }
    }

    fn new_inner(bps: Option<NonZeroU32>) -> Option<Arc<Bucket>> {
        Some(Arc::new(Bucket::new(bps?)))
    }

    async fn acquire(&self, size: NonZeroU32) {
        match &*self.bucket.borrow() {
            None => return,
            Some(bucket) if bucket.try_take(size) => return,
            Some(_) => {}
        }
        let mut bucket = self.bucket.subscribe();
        loop {
            let Some(current) = bucket.borrow_and_update().clone() else {
                return;
            };
            tokio::select! {
                biased;
                // The limit changed: wait for the new one instead.
                _ = bucket.changed() => {}
                () = current.take(size) => return,
            }
        }
    }

    /// Those waiting start over with the new limit, whose bucket is full.
    fn set(&self, limit: Option<NonZeroU32>) {
        self.bucket.send_replace(Self::new_inner(limit));
    }

    fn get(&self) -> Option<NonZeroU32> {
        self.bucket.borrow().as_ref().map(|bucket| bucket.bps)
    }
}

pub struct Limits {
    down: Limit,
    up: Limit,
}

impl Limits {
    pub fn new(config: LimitsConfig) -> Self {
        Self {
            down: Limit::new(config.download_bps),
            up: Limit::new(config.upload_bps),
        }
    }

    pub async fn prepare_for_upload(&self, len: NonZeroU32) -> crate::Result<()> {
        self.up.acquire(len).await;
        Ok(())
    }

    pub async fn prepare_for_download(&self, len: NonZeroU32) -> crate::Result<()> {
        self.down.acquire(len).await;
        Ok(())
    }

    pub fn set_upload_bps(&self, bps: Option<NonZeroU32>) {
        self.up.set(bps);
    }

    pub fn set_download_bps(&self, bps: Option<NonZeroU32>) {
        self.down.set(bps);
    }

    pub fn get_upload_bps(&self) -> Option<NonZeroU32> {
        self.up.get()
    }

    pub fn get_download_bps(&self) -> Option<NonZeroU32> {
        self.down.get()
    }

    pub fn get_config(&self) -> LimitsConfig {
        LimitsConfig {
            upload_bps: self.get_upload_bps(),
            download_bps: self.get_download_bps(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CHUNK: NonZeroU32 = NonZeroU32::new(16 * 1024).unwrap();
    const KIB: u32 = 1024;
    const MIB: u32 = 1024 * 1024;

    #[derive(Clone, Copy, Debug)]
    enum Direction {
        Up,
        Down,
    }

    fn limits(direction: Direction, bps: u32) -> Arc<Limits> {
        let limits = Limits::new(LimitsConfig::default());
        set(&limits, direction, Some(bps));
        Arc::new(limits)
    }

    fn set(limits: &Limits, direction: Direction, bps: Option<u32>) {
        let bps = bps.map(|bps| NonZeroU32::new(bps).unwrap());
        match direction {
            Direction::Up => limits.set_upload_bps(bps),
            Direction::Down => limits.set_download_bps(bps),
        }
    }

    async fn prepare(limits: &Limits, direction: Direction, size: NonZeroU32) {
        match direction {
            Direction::Up => limits.prepare_for_upload(size).await.unwrap(),
            Direction::Down => limits.prepare_for_download(size).await.unwrap(),
        }
    }

    /// What each of `sizes.len()` tasks asking for `sizes[i]` bytes in a loop got, and when.
    async fn run(
        limits: Arc<Limits>,
        direction: Direction,
        sizes: &[NonZeroU32],
        secs: u64,
    ) -> Vec<(Instant, usize)> {
        let grants = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut tasks = tokio::task::JoinSet::new();
        for (task, size) in sizes.iter().copied().enumerate() {
            let (limits, grants) = (limits.clone(), grants.clone());
            tasks.spawn(async move {
                loop {
                    prepare(&limits, direction, size).await;
                    grants.lock().push((Instant::now(), task));
                }
            });
        }
        tokio::time::sleep(Duration::from_secs(secs)).await;
        tasks.shutdown().await;
        std::mem::take(&mut *grants.lock())
    }

    #[tokio::test(start_paused = true)]
    async fn the_average_keeps_to_the_limit_and_a_burst_to_a_second_of_it() {
        for (direction, waiting) in [(Direction::Up, 1), (Direction::Down, 8)] {
            for bps in [100 * KIB, 2 * MIB, 20 * MIB] {
                let case = format!("{direction:?} at {bps} B/s, {waiting} waiting");
                let limits = limits(direction, bps);
                // Idle meanwhile, the bucket stays full and no more.
                tokio::time::sleep(Duration::from_secs(10)).await;
                let start = Instant::now();
                let sizes = vec![CHUNK; waiting];
                let grants = run(limits, direction, &sizes, 60).await;
                let (chunk, rate) = (f64::from(CHUNK.get()), f64::from(bps));

                // Over any stretch of time, no more than the limit and a burst of one second.
                let (mut sent, mut lowest) = (0., 0f64);
                for (at, _) in &grants {
                    let allowed = at.duration_since(start).as_secs_f64() * rate;
                    lowest = lowest.min(sent - allowed);
                    sent += chunk;
                    let over = sent - allowed - lowest;
                    assert!(over <= rate + 1., "{case}: {over} bytes over the limit");
                }
                // No less either: the first burst and the 60 seconds, less the chunk waited
                // for and 2 ms of the timer's.
                let least = 61. * rate - chunk - rate / 500.;
                assert!(sent >= least, "{case}: {sent} bytes, at least {least} due");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn those_waiting_take_turns_whatever_they_ask_for() {
        let sizes = [16, 16, 1, 16, 64].map(|kib| NonZeroU32::new(kib * KIB).unwrap());
        let limits = limits(Direction::Down, 2 * MIB);
        let start = Instant::now();
        let mut grants = run(limits, Direction::Down, &sizes, 60).await;
        // The first burst is there at once, so whoever asks first may take more of it.
        grants.retain(|(at, _)| at.duration_since(start) > Duration::from_secs(1));
        let turns: Vec<usize> = (0..sizes.len())
            .map(|task| grants.iter().filter(|(_, t)| *t == task).count())
            .collect();
        let (least, most) = (turns.iter().min().unwrap(), turns.iter().max().unwrap());
        assert!(*least > 1000 && most - least <= 1, "{turns:?}");
    }

    /// Asks with a limit of a chunk a second whose burst is used up: each waits a second more.
    async fn waiting(limits: &Arc<Limits>, n: usize) -> Vec<tokio::task::JoinHandle<Duration>> {
        let start = Instant::now();
        prepare(limits, Direction::Up, CHUNK).await;
        let tasks = (0..n)
            .map(|_| {
                let limits = limits.clone();
                tokio::spawn(async move {
                    prepare(&limits, Direction::Up, CHUNK).await;
                    start.elapsed()
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(500)).await;
        tasks
    }

    async fn done_at(tasks: Vec<tokio::task::JoinHandle<Duration>>) -> Vec<u128> {
        let mut at = Vec::new();
        for task in tasks {
            // To 10 ms: the timer counts in whole ones.
            at.push((task.await.unwrap().as_millis() + 5) / 10 * 10);
        }
        at.sort();
        at
    }

    #[tokio::test(start_paused = true)]
    async fn those_waiting_go_at_once_when_the_limit_is_removed() {
        let limits = limits(Direction::Up, CHUNK.get());
        let tasks = waiting(&limits, 3).await;
        set(&limits, Direction::Up, None);
        assert_eq!(limits.get_upload_bps(), None);
        assert_eq!(done_at(tasks).await, [500, 500, 500]);
    }

    #[tokio::test(start_paused = true)]
    async fn those_waiting_wait_for_a_changed_limit_from_then_on() {
        // Raised: a burst of two chunks, then four a second.
        let limits = limits(Direction::Up, CHUNK.get());
        let tasks = waiting(&limits, 4).await;
        set(&limits, Direction::Up, Some(2 * CHUNK.get()));
        assert_eq!(limits.get_upload_bps(), NonZeroU32::new(2 * CHUNK.get()));
        assert_eq!(done_at(tasks).await, [500, 500, 1000, 1500]);

        // Lowered: the burst, then a chunk every two seconds.
        set(&limits, Direction::Up, Some(CHUNK.get()));
        let tasks = waiting(&limits, 3).await;
        set(&limits, Direction::Up, Some(CHUNK.get() / 2));
        assert_eq!(done_at(tasks).await, [500, 2500, 4500]);
    }

    #[tokio::test(start_paused = true)]
    async fn one_that_stops_waiting_takes_nothing_and_holds_nobody_up() {
        let limits = limits(Direction::Up, CHUNK.get());
        let mut tasks = waiting(&limits, 4).await;
        // One in the middle, and the one whose turn it is.
        for stopped in [2, 0] {
            let task = tasks.remove(stopped);
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        }
        assert_eq!(done_at(tasks).await, [1000, 2000]);

        // Nobody waits any more, so the next doesn't either.
        tokio::time::sleep(BURST).await;
        let bucket = limits.up.bucket.borrow().clone().unwrap();
        assert!(bucket.try_take(CHUNK));
    }

    #[tokio::test(start_paused = true)]
    async fn a_limit_below_a_chunk_a_second_still_moves() {
        let start = Instant::now();
        let limits = limits(Direction::Down, CHUNK.get() / 16);
        let grants = run(limits, Direction::Down, &[CHUNK], 40).await;
        let at: Vec<u64> = grants
            .iter()
            .map(|(at, _)| at.duration_since(start).as_secs())
            .collect();
        assert_eq!(at, [0, 16, 32]);
    }
}
