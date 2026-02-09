use rand::seq::SliceRandom;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Task {
    id: String,
    payload: String,
}

struct Worker {
    id: usize,
    queue: Arc<Mutex<VecDeque<Task>>>,
    peers: Vec<Arc<Mutex<VecDeque<Task>>>>,
}

impl Worker {
    fn run(&self) {
        let start = Instant::now();
        loop {
            if start.elapsed() > Duration::from_secs(2) {
                println!("worker {} shutting down after demo", self.id);
                break;
            }

            let task = {
                let mut queue = self.queue.lock().expect("queue lock");
                queue.pop_front()
            };

            if let Some(task) = task {
                println!("worker {} executing {}", self.id, task.id);
                thread::sleep(Duration::from_millis(100));
                println!("worker {} completed {}", self.id, task.id);
                continue;
            }

            let mut rng = rand::thread_rng();
            if let Some(peer) = self.peers.choose(&mut rng) {
                let stolen = {
                    let mut queue = peer.lock().expect("peer lock");
                    queue.pop_back()
                };
                if let Some(task) = stolen {
                    println!("worker {} stole {}", self.id, task.id);
                    let mut queue = self.queue.lock().expect("queue lock");
                    queue.push_back(task);
                }
            }

            thread::sleep(Duration::from_millis(50));
        }
    }
}

fn main() {
    let queues: Vec<_> = (0..3).map(|_| Arc::new(Mutex::new(VecDeque::new()))).collect();
    for i in 0..10 {
        let task = Task {
            id: format!("task-{}", i),
            payload: "demo".to_string(),
        };
        let mut queue = queues[i % queues.len()].lock().expect("queue lock");
        queue.push_back(task);
    }

    let mut handles = Vec::new();
    for (id, queue) in queues.iter().cloned().enumerate() {
        let peers: Vec<_> = queues.iter().cloned().filter(|q| !Arc::ptr_eq(q, &queue)).collect();
        let worker = Worker { id, queue, peers };
        handles.push(thread::spawn(move || worker.run()));
    }

    for handle in handles {
        let _ = handle.join();
    }
}
