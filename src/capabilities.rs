use crate::types as t;

#[derive(Default, Clone)]
pub struct CapabilitiesBuilder {
    caps: t::Capabilities,
}

impl CapabilitiesBuilder {
    pub fn new() -> Self {
        Self {
            caps: t::Capabilities::default(),
        }
    }

    pub fn supports_configuration_done_request(mut self, v: bool) -> Self {
        self.caps.supports_configuration_done_request = Some(v);
        self
    }
    pub fn supports_evaluate_for_hovers(mut self, v: bool) -> Self {
        self.caps.supports_evaluate_for_hovers = Some(v);
        self
    }
    pub fn supports_cancel_request(mut self, v: bool) -> Self {
        self.caps.supports_cancel_request = Some(v);
        self
    }
    pub fn build(self) -> t::Capabilities {
        self.caps
    }
}
