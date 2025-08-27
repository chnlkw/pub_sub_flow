// create async pub and sub struct

use std::{
    fmt::Debug,
    ops::{AddAssign, SubAssign},
    sync::Weak,
};

use tokio::sync::{RwLockReadGuard, RwLockWriteGuard, mpsc, oneshot};

use std::sync::Arc;
use tokio::sync::RwLock;

pub struct Cell<T> {
    pub value: [RwLock<T>; 2],
}

impl<T> Cell<T> {
    pub fn new(val0: T, val1: T) -> Self {
        Self {
            value: [RwLock::new(val0), RwLock::new(val1)],
        }
    }
}

pub struct Pub<T: 'static> {
    pub cell: Arc<Cell<T>>,
    pub pos: usize,
    pub guard: RwLockWriteGuard<'static, T>,
}

impl<T: Clone + Send + Sync + 'static> Pub<T> {
    pub async fn send(&mut self, v: T) {
        *self.guard = v;
        self.pos = (self.pos + 1) % 2;
        self.guard = unsafe { std::mem::transmute(self.cell.value[self.pos].write().await) };
    }
}

pub struct Sub<T: 'static> {
    pub cell: Weak<Cell<T>>,
    pub pos: usize,
    pub guard: Option<RwLockReadGuard<'static, T>>,
}

impl<T: 'static> Sub<T> {
    async fn clone(&self) -> Self {
        Self {
            cell: self.cell.clone(),
            pos: self.pos,
            guard: Some(unsafe {
                std::mem::transmute(self.cell.upgrade().unwrap().value[self.pos].read().await)
            }),
        }
    }
}

impl<T: Clone + Send + Sync + 'static> Sub<T> {
    pub async fn recv(&mut self) -> Option<T> {
        self.pos = (self.pos + 1) % 2;
        self.guard = None;
        match self.cell.upgrade() {
            Some(v) => {
                let guard: RwLockReadGuard<'static, T> =
                    unsafe { std::mem::transmute(v.value[self.pos].read().await) };
                let v: T = guard.clone();
                self.guard = Some(guard);
                Some(v)
            }
            None => None,
        }
    }
}

pub async fn channel<T: Clone + Send + Sync + 'static + Default>() -> (Pub<T>, Sub<T>) {
    let cell = Arc::new(Cell::new(Default::default(), Default::default()));
    (
        Pub {
            cell: cell.clone(),
            pos: 0,
            guard: unsafe { std::mem::transmute(cell.value[0].write().await) },
        },
        Sub {
            cell: Arc::downgrade(&cell),
            pos: 1,
            guard: Some(unsafe { std::mem::transmute(cell.value[1].read().await) }),
        },
    )
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
enum Diff<T: Clone + Debug + Default + Sync + Send> {
    #[default]
    Empty,
    Add(T),
    Del(T),
}

async fn make<T, Fn, Fut>(f: Fn) -> Sub<Diff<T>>
where
    T: Clone + Send + Sync + Default + Debug + 'static,
    Fn: FnOnce(Pub<Diff<T>>) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = channel::<Diff<T>>().await;
    tokio::spawn(f(tx));
    rx
}
async fn window_rolling<T: Clone + Send + Debug + 'static + Default + Sync + Send>(
    input: Vec<T>,
    window_size: usize,
) -> Sub<Diff<T>> {
    // 由于 window_rolling 需要返回一个 Subscriber<Diff<T>>，但滑动窗口逻辑需要异步处理，
    // 这里我们启动一个 tokio 任务来处理滑动窗口并发送 Diff。

    make(|mut tx| async move {
        // 只用游标，不保留窗口 Vec
        let mut cursor: usize = 0;
        let len = input.len();
        while cursor < len {
            if cursor >= window_size {
                // 移除最早的元素
                let del = input[cursor - window_size].clone();
                let _ = tx.send(Diff::Del(del)).await;
            }
            let added = input[cursor].clone();
            let _ = tx.send(Diff::Add(added)).await;
            cursor += 1;
        }
    })
    .await
}

#[async_trait::async_trait]
trait E<T: Clone + Debug + Default + Send + Sync + 'static> {
    async fn recv(&mut self) -> Option<Diff<T>>;
}
#[async_trait::async_trait]
impl<T: Clone + Debug + Default + Send + Sync + 'static> E<T> for Sub<Diff<T>> {
    async fn recv(&mut self) -> Option<Diff<T>> {
        self.recv().await
    }
}

trait Ext<T: Clone + Debug + Default + Send + Sync + 'static + AddAssign + SubAssign>:
    E<T> + Sized + Send + Sync + 'static
{
    async fn sum(mut self) -> Sub<Diff<T>> {
        let x = make(|mut tx| async move {
            let mut s: T = Default::default();
            while let Some(x) = self.recv().await {
                match x {
                    Diff::Empty => todo!(),
                    Diff::Add(x) => s += x,
                    Diff::Del(x) => s -= x,
                }
                tx.send(Diff::Add(s.clone())).await;
                tx.send(Diff::Del(s.clone())).await;
            }
        })
        .await;
        x
    }
}

impl<T, U> Ext<T> for U
where
    T: Clone + Debug + Default + Send + Sync + 'static + AddAssign + SubAssign,
    U: E<T> + Sized + Send + Sync + 'static,
{
}

fn main() {
    println!("Hello, world!");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_window_rolling() {
        let input = vec![1, 2, 3, 4, 5];
        let window_size = 3;
        let mut subscriber = window_rolling(input, window_size).await;
        let mut diffs = Vec::new();
        while let Some(diff) = subscriber.recv().await {
            diffs.push(diff);
        }
        assert_eq!(
            diffs,
            vec![
                Diff::Add(1),
                Diff::Add(2),
                Diff::Add(3),
                Diff::Del(1),
                Diff::Add(4),
                Diff::Del(2),
                Diff::Add(5),
            ]
        );
    }
}
#[tokio::test]
async fn test_window_rolling_sum() {
    use Diff::{Add, Del};
    let input = vec![1., 2., 3., 4., 5.];
    let window_size = 3;
    let subscriber = window_rolling(input, window_size).await;
    let mut sum_subscriber = subscriber.sum().await;
    let mut sums = Vec::new();
    while let Some(diff) = sum_subscriber.recv().await {
        sums.push(diff);
    }
    // 期望的行为：每次窗口变化后，输出当前窗口的和
    // 例如窗口为[1,2,3]时和为6，滑动后[2,3,4]和为9，依次类推
    // 由于Diff::Add/Del的具体语义依赖于实现，这里假设每次Add/Del都反映当前窗口和
    // 你可以根据实际Diff定义调整断言
    assert_eq!(
        sums,
        vec![
            Add(1.0),
            Del(1.0),
            Add(3.0),
            Del(3.0),
            Add(6.0),
            Del(6.0),
            Add(5.0),
            Del(5.0),
            Add(9.0),
            Del(9.0),
            Add(7.0),
            Del(7.0),
            Add(12.0),
            Del(12.0)
        ]
    );
}
