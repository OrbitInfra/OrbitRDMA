use super::*;
use orbit_rdma::InlineSubmission;

pub(super) struct InlineOrbit<'a> {
    pub cfg: &'a Load,
    pub group: &'a mut CompletionGroup,
    pub queues: &'a [QueueId],
    pub buffers: Vec<Vec<u8>>,
    pub pending: Vec<VecDeque<(Ticket, InlineSubmission)>>,
}
impl Sender for InlineOrbit<'_> {
    fn post(&mut self, t: Ticket) -> Result {
        let bytes = &mut self.buffers[self.cfg.slot(t)][self.cfg.range(t.seq)];
        bytes[..8].copy_from_slice(&t.tag());
        let sent = self.group.send_inline(self.queues[t.q], bytes)?;
        if sent.status != PostStatus::Complete {
            return Err("uncertain inline SEND".into());
        }
        self.pending[t.q].push_back((t, sent));
        Ok(())
    }
    fn poll(&mut self, done: &mut Vec<Ticket>) -> Result {
        let count = self.group.progress()?;
        if count == 0 {
            return Ok(());
        }
        for q in &mut self.pending {
            while let Some((_, sent)) = q.front() {
                match sent.completion()? {
                    None => break,
                    Some(Outcome::Success { bytes, .. }) if bytes as usize == self.cfg.bytes => {
                        done.push(q.pop_front().ok_or("missing inline receipt")?.0);
                    }
                    _ => return Err("inline SEND completion failed".into()),
                }
            }
        }
        if done.len() != count {
            return Err("unrouted inline CQE".into());
        }
        Ok(())
    }
}
