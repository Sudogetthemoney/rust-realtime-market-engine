//! Bybit endpoint topology matrix (V3.1 smoke / integrity).
//!
//! Demo REST trading must never share testnet/mainnet private WS.
//! Public linear market data for demo may use mainnet public stream (Bybit docs).

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndpointProfile {
    Demo,
    Testnet,
    MainnetLive,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EndpointMatrix {
    pub profile: EndpointProfile,
    pub rest_trading: &'static str,
    pub private_ws: &'static str,
    pub public_linear_ws: &'static str,
}

pub const REST_DEMO: &str = "https://api-demo.bybit.com";
pub const REST_TESTNET: &str = "https://api-testnet.bybit.com";
pub const REST_MAINNET: &str = "https://api.bybit.com";

pub const PRIVATE_WS_DEMO: &str = "wss://stream-demo.bybit.com/v5/private";
pub const PRIVATE_WS_TESTNET: &str = "wss://stream-testnet.bybit.com/v5/private";
pub const PRIVATE_WS_MAINNET: &str = "wss://stream.bybit.com/v5/private";

pub const PUBLIC_LINEAR_MAIN: &str = "wss://stream.bybit.com/v5/public/linear";
pub const PUBLIC_LINEAR_TESTNET: &str = "wss://stream-testnet.bybit.com/v5/public/linear";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EndpointMatrixError {
    DemoAndTestnetBothTrue,
}

impl std::fmt::Display for EndpointMatrixError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EndpointMatrixError::DemoAndTestnetBothTrue => write!(
                f,
                "invalid exchange flags: bybit_demo=true AND bybit_testnet=true (fail closed)"
            ),
        }
    }
}

/// Resolve topology. `demo+testnet` is invalid and must fail closed.
pub fn resolve_endpoint_matrix(
    bybit_demo: bool,
    bybit_testnet: bool,
) -> Result<EndpointMatrix, EndpointMatrixError> {
    if bybit_demo && bybit_testnet {
        return Err(EndpointMatrixError::DemoAndTestnetBothTrue);
    }
    if bybit_demo {
        return Ok(EndpointMatrix {
            profile: EndpointProfile::Demo,
            rest_trading: REST_DEMO,
            private_ws: PRIVATE_WS_DEMO,
            // Bybit demo: public market data identical to mainnet public stream.
            public_linear_ws: PUBLIC_LINEAR_MAIN,
        });
    }
    if bybit_testnet {
        return Ok(EndpointMatrix {
            profile: EndpointProfile::Testnet,
            rest_trading: REST_TESTNET,
            private_ws: PRIVATE_WS_TESTNET,
            public_linear_ws: PUBLIC_LINEAR_TESTNET,
        });
    }
    Ok(EndpointMatrix {
        profile: EndpointProfile::MainnetLive,
        rest_trading: REST_MAINNET,
        private_ws: PRIVATE_WS_MAINNET,
        public_linear_ws: PUBLIC_LINEAR_MAIN,
    })
}

pub fn assert_demo_topology(m: &EndpointMatrix) -> bool {
    m.profile == EndpointProfile::Demo
        && m.rest_trading == REST_DEMO
        && m.private_ws == PRIVATE_WS_DEMO
        && m.public_linear_ws == PUBLIC_LINEAR_MAIN
        && !m.private_ws.contains("testnet")
        && !m.rest_trading.contains("testnet")
        && m.rest_trading != REST_MAINNET
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demo_maps_to_demo_rest_and_demo_private_ws() {
        let m = resolve_endpoint_matrix(true, false).unwrap();
        assert!(assert_demo_topology(&m));
        assert_eq!(m.private_ws, "wss://stream-demo.bybit.com/v5/private");
        assert_eq!(m.rest_trading, "https://api-demo.bybit.com");
        assert_eq!(m.public_linear_ws, "wss://stream.bybit.com/v5/public/linear");
    }

    #[test]
    fn testnet_maps_to_testnet_endpoints() {
        let m = resolve_endpoint_matrix(false, true).unwrap();
        assert_eq!(m.profile, EndpointProfile::Testnet);
        assert_eq!(m.rest_trading, REST_TESTNET);
        assert_eq!(m.private_ws, PRIVATE_WS_TESTNET);
        assert_eq!(m.public_linear_ws, PUBLIC_LINEAR_TESTNET);
    }

    #[test]
    fn demo_plus_testnet_fail_closed() {
        assert_eq!(
            resolve_endpoint_matrix(true, true),
            Err(EndpointMatrixError::DemoAndTestnetBothTrue)
        );
    }

    #[test]
    fn demo_private_never_testnet_or_mainnet_private() {
        let m = resolve_endpoint_matrix(true, false).unwrap();
        assert!(!m.private_ws.contains("stream-testnet"));
        assert_ne!(m.private_ws, PRIVATE_WS_MAINNET);
        assert_ne!(m.rest_trading, REST_MAINNET);
    }
}
