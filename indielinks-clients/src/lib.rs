// Copyright (C) 2025-2026 Michael Herstine <sp1ff@pobox.com>
//
// This file is part of indielinks.
//
// indielinks is free software: you can redistribute it and/or modify it under the terms of the GNU
// General Public License as published by the Free Software Foundation, either version 3 of the
// License, or (at your option) any later version.
//
// indielinks is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without
// even the implied warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
// General Public License for more details.
//
// You should have received a copy of the GNU General Public License along with indielinks.  If not,
// see <http://www.gnu.org/licenses/>.

#[path = "add-link.rs"]
pub mod add_link;
#[path = "add-user.rs"]
pub mod add_user;
pub mod client;
pub mod import;
#[path = "import-indielinks.rs"]
pub mod import_indielinks;
#[path = "import-onetab.rs"]
pub mod import_onetab;
#[path = "import-pinboard.rs"]
pub mod import_pinboard;
#[path = "raft-logs.rs"]
pub mod raft_logs;
pub mod service;
