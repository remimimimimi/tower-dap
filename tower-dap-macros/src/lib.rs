use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, DeriveInput};

#[proc_macro_derive(DapRouter)]
pub fn derive_dap_router(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let ident = input.ident;
    // Implement tower_dap::Router for the target type by mapping commands to DebugAdapter methods.
    // This mirrors the server's built-in routing using the helper macros for parsing/serialization.
    let expanded = quote! {
        #[async_trait::async_trait]
        impl tower_dap::Router for #ident {
            async fn route_request(
                &self,
                client: &tower_dap::Client,
                req: &tower_dap::RequestMessage,
            ) -> Result<Option<serde_json::Value>, tower_dap::DapError> {
                let result = tower_dap::dispatch::dispatch_debug_adapter(self, client, req).await?;
                Ok(result.body)
            }
        }
    };
    TokenStream::from(expanded)
}
