use crate::info;
use async_graphql::*;
use reqwest::RequestBuilder;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tracing::{error, info, instrument};

// Pull in global types.
use super::types as global;

pub mod types;

#[derive(Default, Debug)]
pub struct FaasQueries;

#[derive(Serialize, Deserialize, Debug)]
struct ClinksUnix {
    clinks: u64,
    unix: u64,
}

// Define the schema's query entry points. Any methods defined in this
// section will appear in the schema.

#[doc = "These queries are used to access our \"Functions as a Service\" \
     services."]
#[Object]
impl FaasQueries {
    #[doc = "Converts \"clinks\" to a Unix timestamp (seconds since Jan 1, \
        1970 UTC.)"]
    #[graphql(deprecation = "This is a test API and will be removed.")]
    #[instrument(skip(self))]
    async fn clinks_to_unix(&self, clinks: u64) -> u64 {
        info!("Processing Clinks: {clinks}");

        let res: Option<reqwest::Response> = reqwest::get(format!(
            "https://ad-services.fnal.gov/faas/clinks/{}",
            clinks
        ))
        .await
        .ok();

        if let Some(resp) = res {
            match resp.json::<ClinksUnix>().await {
                Ok(clunx) => {
                    info!("[ClinksToUnix] show unix value {0}", clunx.unix);
                    clunx.unix
                }
                Ok(clunx) => {
                    info!("[ClinksToUnix] show unix value {0}", clunx.unix);
                    clunx.unix
                }

                Err(er) => {
                    info!("Error: {er}");
                    0
                }
            }
        } else {
            info!("Response was not received");
            0
        }
    }

    #[doc = "Converts a Unix timestamp (seconds since Jan 1, 1970 UTC) into \
         \"clinks\". Since there is a range of Unix time that can't be \
         represented in \"clinks\", `null` will be returned when the \
         conversion fails."]
    #[graphql(deprecation = "This is a test API and will be removed.")]
    #[instrument(skip(self))]
    async fn unix_to_clinks(&self, unix: u64) -> Option<u64> {
        info!("[UnixToClinks] Processing Unix: {unix}");

        let res: Option<reqwest::Response> = reqwest::get(format!(
            "https://ad-services.fnal.gov/faas/unix/{}",
            unix
        ))
        .await
        .ok();

        if let Some(resp) = res {
            match resp.json::<ClinksUnix>().await {
                Ok(clunx) => {
                    info!("[UnixToClinks] show clinks value {0}", clunx.clinks);
                    Some(clunx.clinks)
                }
                Ok(clunx) => {
                    info!("[UnixToClinks] show clinks value {0}", clunx.clinks);
                    Some(clunx.clinks)
                }
                Err(er) => {
                    info!("Error: {er}");
                    Some(0)
                }
            }
        } else {
            info!("Response was not received");
            Some(0)
        }
    }

    #[doc = "Retrieve all systems"]
    #[instrument(skip(self))]
    async fn retrieve_systems(&self) -> HashMap<String, String> {
        use futures::TryFutureExt;
        info!("Made it to Retrieve systems");


        let m = reqwest::get("https://ad-services.fnal.gov/faas/systems")
            .and_then(|r| r.json::<HashMap<String, String>>())
            .await
            .unwrap_or_default();
        info!("[AcsysProxy] Retrieve all systems - Lets see {:?}", m);
        m
    }

    #[doc = "Retrieve all scans"]
    #[instrument(skip(self))]
    async fn retrieve_scans(&self) -> HashMap<String, String> {
        use futures::TryFutureExt;
        info!("Made it to retrieve all scans");
        let m = reqwest::get("https://ad-services.fnal.gov/faas/scans")
            .and_then(|r| r.json::<HashMap<String, String>>())
            .await
            .unwrap_or_default();
        info!("[AcsysProxy] Retrieve all scans - Lets see {:?}", m);
        m
    }

    #[doc = "Retrieve all scans by System Id"]
    #[instrument(skip(self))]
    async fn retrieve_scans_by_system_id(
        &self, system_id: String,
    ) -> HashMap<String, String> {
        use futures::TryFutureExt;
        info!("Retrieve all scans by system id");
        let m = reqwest::get(format!(
            "https://ad-services.fnal.gov/faas/scans/{}",
            system_id
        ))
        .and_then(|r| r.json::<HashMap<String, String>>())
        .await
        .unwrap_or_default();
        info!("[AcsysProxy] Retrieve all scans - Lets see {:?}", m);
        m
    }

    #[doc = "Retrieve scans by Scan Id"]
    #[instrument(skip(self))]
    async fn retrieve_scan_by_id(
        &self, scan_id: String,
    ) -> HashMap<String, String> {
    async fn retrieve_scan_by_id(
        &self, scan_id: String,
    ) -> HashMap<String, String> {
        use futures::TryFutureExt;
        info!(
            "[AcsysProxy] Retrieve scans by scan id with scan id {}",
            scan_id
        );
        info!(
            "[AcsysProxy] Retrieve scans by scan id with scan id {}",
            scan_id
        );
        let m = reqwest::get(format!(
            "https://ad-services.fnal.gov/faas/scan/{}",
            scan_id
        ))
        .and_then(|r| r.json::<HashMap<String, String>>())
        .await
        .unwrap_or_default();
        info!("[AcsysProxy] Retrieve scan - Lets see {:?}", m);
        m
    }

    #[doc = "Retrieve system by system id"]
    #[instrument(skip(self))]
    async fn retrieve_system(
        &self, system_id: String,
    ) -> HashMap<String, String> {
    async fn retrieve_system(
        &self, system_id: String,
    ) -> HashMap<String, String> {
        use futures::TryFutureExt;

        let m = reqwest::get(format!(
            "https://ad-services.fnal.gov/faas/system/{}",
            system_id
        ))
        .and_then(|r| r.json::<HashMap<String, String>>())
        .await
        .unwrap_or_default();

        m
    }

    #[doc = "Retrieve scanner config by system id and scanner type"]
    #[instrument(skip(self))]
    async fn retrieve_scanner_config_by_system_id_and_scanner_type(
        &self, system_id: String, scanner_type: String,
    ) -> HashMap<String, String> {
        use futures::TryFutureExt;
        info!(
            "[AcsysProxy] Retrieve Scanner config by system id and scanner type"
        );
        let m = reqwest::get(format!(
            "https://ad-services.fnal.gov/faas/retrieve-scanner-config-by-system-and-scanner-type/{}/{}",
            system_id, scanner_type
        ))
        .and_then(|r| r.json::<HashMap<String, String>>())
        .await
        .unwrap_or_default();
        info!(
            "[AcsysProxy] Retrieve Scanner Config by System id and scanner type - Lets see {:?}",
            m
        );
        m
    }

    #[doc = "Retrieve progress value from postgres"]
    #[instrument(skip(self))]
    async fn retrieve_scan_progress(&self, scan_id: String) -> String {
        use futures::TryFutureExt;
        info!("Made it to retrieve scan progress");
        let m = reqwest::get(format!(
            "https://ad-services.fnal.gov/faas/progress-value-during-scan/{}",
            scan_id
        ))
        .and_then(|r| r.text())
        .await
        .unwrap_or_default();

        m
    }

    #[doc = "Retrieve all scan results"]
    #[instrument(skip(self))]
    async fn retrieve_scan_results(
        &self,
    ) -> Vec<HashMap<String, serde_json::Value>> {
        use futures::TryFutureExt;
        info!("Made it to retrieve all scan results");
        let m = reqwest::get("https://ad-services.fnal.gov/faas/scan-results")
            .and_then(|r| r.json::<Vec<HashMap<String, serde_json::Value>>>())
            .await
            .unwrap_or_default();
        info!("[AcsysProxy] Retrieve all scan results - Lets see {:?}", m);
        m
    }

    #[doc = "Retrieve single individual scan result"]
    #[instrument(skip(self))]
    async fn retrieve_scan_result_individual(
        &self, scan_id: String,
    ) -> HashMap<String, serde_json::Value> {
        use futures::TryFutureExt;
        info!("made it to retrieve individual scan result");
        let m = reqwest::get(format!(
            "https://ad-services.fnal.gov/faas/scan-result-indiv/{}",
            scan_id
        ))
        .and_then(|r| r.json::<HashMap<String, serde_json::Value>>())
        .await
        .unwrap_or_default();
        info!(
            "[AcsysProxy] Retrieve individual scan result - Lets see {:?}",
            m
        );
        m
    }
}

#[derive(Default)]
pub struct FaasMutations;

#[doc = "These mutations are used to access our \"Functions as a Service\" \
     services."]
#[Object]
impl FaasMutations {
    #[doc = "Runs a full Allison Scan with user-defined parameters."]
    async fn start_scan(
        &self, _ctxt: &Context<'_>, parameters: types::ScanParameters,
    ) -> Option<String> {
        println!("[AcsysProxy] starting scan");
        //println!("[AcsysProxy] show token {}", _ctxt.data::<global::AuthInfo>().unwrap().token().unwrap());
        let client = reqwest::Client::new();
        let res = client
            .post("https://ad-services.fnal.gov/faas/start-scan-fin")
            .bearer_auth(
                _ctxt.data::<global::AuthInfo>().unwrap().token().unwrap(),
            )
            .json(&parameters)
            .send()
            .await
            .ok()?;

        println!("[AcsysProxy] show res status {}", res.status());
        Some(String::from("Full Allison Scan Started - with parameters"))
    }

    #[doc = "Verify scan parameters before a scan is started"]
    async fn verify_scan_parameters(
        &self, parameters: types::ScanParameters,
    ) -> String {
        //#info!("Verifying scan parameters - show parameters {}\n", parameters);
        println!("made it to verifying scan parameters");
        let client = reqwest::Client::new();
        match client
            .post("https://ad-services.fnal.gov/faas/verify-scan-parameters")
            .json(&parameters)
            .send()
            .await
        {
            Ok(resp) => {
                let body = resp.text().await.unwrap_or_default();
                info!("[AcsysProxy] verify_scan_parameters result: {}", body);
                body
            }
            Err(e) => {
                error!(
                    "[AcsysProxy] verify_scan_parameters request failed: {e:?}"
                );
                format!("Error: {e}")
            }
        }
    }
}
