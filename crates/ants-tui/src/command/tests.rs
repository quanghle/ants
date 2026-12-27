//! Tests of the command bar: what its behaviours share, and the behaviours, one submodule each.

use ants_proto::{ChannelEntry, Questions, StatusEvent, StatusUpdate};

use super::*;
use crate::acts::Change;
use crate::command::Status;
use crate::exec::{Done, Outcome};
use crate::forward;
use crate::live;
use crate::reads::Read;
use crate::test_support::live::{at, message, request, user};
use crate::test_support::{model, typed};
use crate::{nav, thread};

mod assistant;
mod attach;
mod channel;
mod forge;
mod milestone;
mod notes;
mod quoting;
mod send;
mod slash;
