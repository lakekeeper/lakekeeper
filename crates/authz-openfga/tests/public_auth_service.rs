use lakekeeper_authz_openfga::OpenFgaAuthService;
use openfga_client::tonic::transport::Channel;

#[tokio::test]
async fn public_constructor_accepts_a_configured_channel() {
    let channel = Channel::from_static("http://127.0.0.1:1").connect_lazy();
    let service = OpenFgaAuthService::new(channel, None);
    let _: OpenFgaAuthService = service;
}
