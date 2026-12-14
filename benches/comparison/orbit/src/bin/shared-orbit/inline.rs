use super::*;

pub(super) struct InlineOrbit<'a> {
    pub cfg: &'a Load,
    pub group: &'a mut CqGroup<Ticket>,
    pub queues: &'a [MemberId],
    pub buffers: Vec<Vec<u8>>,
}

impl Sender for InlineOrbit<'_> {
    fn post(&mut self, t: Ticket) -> Result {
        let bytes = &mut self.buffers[self.cfg.slot(t)][self.cfg.range(t.seq)];
        bytes[..8].copy_from_slice(&t.tag());
        let (_, outcome) = self
            .group
            .post_send_one(self.queues[t.q], SendWr::send_inline(bytes), t)
            .map_err(|(e, _)| e)?;
        if outcome.uncertain || outcome.accepted != 1 {
            return Err("uncertain inline SEND".into());
        }
        Ok(())
    }

    fn poll(&mut self, done: &mut Vec<Ticket>) -> Result {
        let mut failed = false;
        let expected_bytes = self.cfg.bytes as u32;
        let count = self.group.poll(|_, c| {
            if matches!(c.status, CompletionStatus::Success { bytes, .. } if bytes == expected_bytes)
            {
                done.push(c.token);
            } else {
                failed = true;
            }
        })?;
        if failed || done.len() != count {
            return Err("inline SEND completion failed or unrouted".into());
        }
        Ok(())
    }
}
