// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use super::Layout;

impl Layout {
    pub(crate) fn pack_counter_key(&self, prefix: &[u8]) -> Vec<u8> {
        self.counter.pack(&(prefix,))
    }
}
