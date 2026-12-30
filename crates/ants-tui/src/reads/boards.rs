//! Shared task board delta.
use crate::board::Boards;
use ants_proto::{Board, BoardPrefix, Task, TaskDue, TaskId};
/// Changed task, board and queue keys. A key with no value was deleted or cannot be read as its own entry.
#[derive(Debug, Clone, Default)]
pub struct BoardChanges {
    pub tasks: Vec<(String, Option<Task>)>,
    pub boards: Vec<(String, Option<Board>)>,
    pub queue: Vec<(String, Option<TaskDue>)>,
    pub queue_reset: bool,
}

impl BoardChanges {
    pub fn empty(&self) -> bool {
        self.tasks.is_empty() && self.boards.is_empty() && self.queue.is_empty() && !self.queue_reset
    }

    pub fn apply(self, boards: &mut Boards) {
        for (key, board) in self.boards {
            boards.boards.retain(|old| old.prefix.as_str() != key);
            if let Some(board) = board {
                boards.boards.push(board);
            } else if let Ok(prefix) = key.parse::<BoardPrefix>() {
                boards.set =
                    ants_proto::TaskSet::new(boards.set.tasks().filter(|task| task.id.board() != prefix).cloned());
            }
        }
        boards.boards.sort_by(|a, b| a.prefix.cmp(&b.prefix));
        for (key, task) in self.tasks {
            let Ok(id) = TaskId::from_key(&key) else { continue };
            if let Some(task) = task {
                boards.set.insert(task);
            } else if boards.set.get(&id).is_some() {
                boards.set = ants_proto::TaskSet::new(boards.set.tasks().filter(|task| task.id != id).cloned());
            }
        }
        if self.queue_reset {
            boards.queue.clear();
        }
        for (key, due) in self.queue {
            boards.queue.retain(|old| old.key() != key);
            if let Some(due) = due {
                boards.queue.push(due);
            }
        }
        boards.queue.sort_by(ants_proto::due_order);
    }
}
