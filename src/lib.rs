use gtfs_realtime::{FeedEntity, FeedHeader, FeedMessage, VehiclePosition};
use serde::Deserialize;
use std::collections::HashMap;
use std::error::Error;
use std::time::UNIX_EPOCH;
use chrono::Datelike; // Import Datelike for date.weekday()

#[derive(Debug, Deserialize)]
pub struct BustimeResponse {
    #[serde(rename = "bustime-response")]
    pub response: BustimeBody,
}

#[derive(Debug, Deserialize)]
pub struct BustimeBody {
    #[serde(default)]
    pub vehicle: Vec<Vehicle>,
    #[serde(default)]
    pub error: Vec<BustimeError>,
    #[serde(default)]
    pub prd: Vec<Prediction>,
}

#[derive(Debug, Deserialize)]
pub struct BustimeError {
    pub msg: String,
}

#[derive(Debug, Deserialize)]
pub struct Vehicle {
    pub vid: String,
    pub tmstmp: String,
    #[serde(deserialize_with = "deserialize_string_or_float")]
    pub lat: f64,
    #[serde(deserialize_with = "deserialize_string_or_float")]
    pub lon: f64,
    #[serde(deserialize_with = "deserialize_string_or_int")]
    pub hdg: i32,
    pub pid: i32,
    pub rt: String,
    pub des: String,
    pub pdist: Option<i32>,
    pub dly: Option<bool>,
    #[serde(deserialize_with = "deserialize_optional_string_or_int", default)]
    pub spd: Option<i32>,
    pub tatripid: Option<String>,
    pub tablockid: Option<String>,
    pub zone: Option<String>,
    pub mode: Option<i32>,
    pub psgld: Option<String>,
    pub stst: Option<i32>, // Scheduled Start Time (seconds from midnight)
    pub stsd: Option<String>, // Scheduled Start Date (YYYY-MM-DD)
}

#[derive(Debug, Deserialize)]
pub struct Prediction {
    pub tmstmp: String,
    pub typ: String, // "A" for arrival, "D" for departure
    pub stpnm: String,
    pub stpid: String,
    pub vid: String,
    pub dstp: i32, // Distance to stop
    pub rt: String,
    pub rtdd: String,
    pub rtdir: String,
    pub des: String,
    pub prdtm: String, // Predicted time (Unix timestamp ms or YYYYMMDD HH:MM)
    pub tablockid: String,
    pub tatripid: String,
    pub origtatripno: String,
    pub dly: bool,
    pub prdctdn: String, // "DUE" or minutes
    pub zone: Option<String>,
    pub psgld: Option<String>,
    pub stst: Option<i32>, // Scheduled start time
    pub stsd: Option<String>, // Scheduled start date
    pub flagstop: Option<i32>,
}

fn deserialize_string_or_float<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrFloat {
        String(String),
        Float(f64),
    }

    match StringOrFloat::deserialize(deserializer)? {
        StringOrFloat::String(s) => s.parse().map_err(serde::de::Error::custom),
        StringOrFloat::Float(f) => Ok(f),
    }
}

fn deserialize_string_or_int<'de, D>(deserializer: D) -> Result<i32, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrInt {
        String(String),
        Int(i32),
    }

    match StringOrInt::deserialize(deserializer)? {
        StringOrInt::String(s) => s.parse().map_err(serde::de::Error::custom),
        StringOrInt::Int(i) => Ok(i),
    }
}

fn deserialize_optional_string_or_int<'de, D>(deserializer: D) -> Result<Option<i32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrInt {
        String(String),
        Int(i32),
    }

    match Option::<StringOrInt>::deserialize(deserializer)? {
        Some(StringOrInt::String(s)) => {
            if s.is_empty() {
                Ok(None)
            } else {
                s.parse().map(Some).map_err(serde::de::Error::custom)
            }
        },
        Some(StringOrInt::Int(i)) => Ok(Some(i)),
        None => Ok(None),
    }
}

fn parse_cta_timestamp(s: &str) -> Option<i64> {
    use chrono::{TimeZone, Utc};
    use chrono_tz::America::Chicago;

    // Try parsing as unix milliseconds first
    if let Ok(ms) = s.parse::<i64>() {
        return Some(ms / 1000);
    }
    
    // Parse "YYYYMMDD HH:MM:SS" with Chicago timezone
    if let Ok(naive_dt) = chrono::NaiveDateTime::parse_from_str(s, "%Y%m%d %H:%M:%S") {
        match Chicago.from_local_datetime(&naive_dt) {
            chrono::MappedLocalTime::Single(dt) => return Some(dt.with_timezone(&Utc).timestamp()),
            chrono::MappedLocalTime::Ambiguous(min, max) => {
                let now = Utc::now();
                let min_diff = (now.signed_duration_since(min.with_timezone(&Utc))).abs();
                let max_diff = (now.signed_duration_since(max.with_timezone(&Utc))).abs();
                
                if min_diff < max_diff {
                    return Some(min.with_timezone(&Utc).timestamp());
                } else {
                    return Some(max.with_timezone(&Utc).timestamp());
                }
            },
            chrono::MappedLocalTime::None => return None,
        }
    }

    // Fallback to "YYYYMMDD HH:MM" format (old format, just in case)
    if let Ok(naive_dt) = chrono::NaiveDateTime::parse_from_str(s, "%Y%m%d %H:%M") {
         match Chicago.from_local_datetime(&naive_dt) {
            chrono::MappedLocalTime::Single(dt) => return Some(dt.with_timezone(&Utc).timestamp()),
             chrono::MappedLocalTime::Ambiguous(min, max) => {
                 // Same logic for minutes resolution if needed
                let now = Utc::now();
                let min_diff = (now.signed_duration_since(min.with_timezone(&Utc))).abs();
                let max_diff = (now.signed_duration_since(max.with_timezone(&Utc))).abs();
                if min_diff < max_diff {
                    return Some(min.with_timezone(&Utc).timestamp());
                } else {
                    return Some(max.with_timezone(&Utc).timestamp());
                }
             },
            chrono::MappedLocalTime::None => return None,
        }
    }
    
    None
}

pub async fn get_cta_bus_gtfs_rt(
    gtfs: &gtfs_structures::Gtfs,
    api_key: &str,
) -> Result<FeedMessage, Box<dyn Error + Sync + Send>> {
    let client = reqwest::Client::new();
    
    // API requires `rt` parameter, max 10 routes per request.
    // Collect all route IDs
    let route_ids: Vec<String> = gtfs.routes.keys().cloned().collect();
    let chunks = route_ids.chunks(10);
    
    let mut tasks = Vec::new();

    for chunk in chunks {
        let routes_arg = chunk.join(",");
        let url = format!(
            "https://www.ctabustracker.com/bustime/api/v3/getvehicles?key={}&rt={}&format=json&tmres=s",
            api_key, routes_arg
        );
        let client_clone = client.clone();
        
        tasks.push(tokio::spawn(async move {
            let resp = client_clone.get(&url).send().await?;
            let text = resp.text().await?;
            Ok::<String, reqwest::Error>(text)
        }));
    }

    let results = futures::future::join_all(tasks).await;
    
    let mut all_vehicles = Vec::new();

    for res in results {
        match res {
            Ok(Ok(text)) => {
                 match serde_json::from_str::<BustimeResponse>(&text) {
                    Ok(v) => {
                        all_vehicles.extend(v.response.vehicle);
                        if !v.response.error.is_empty() {
                            println!("API Errors for chunk: {:?}", v.response.error);
                        }
                    },
                    Err(e) => {
                         println!("Failed to parse CTA response chunk: {} error: {}", text, e);
                    }
                 }
            },
            Ok(Err(e)) => println!("Request failed: {}", e),
            Err(e) => println!("Join error: {}", e),
        }
    }

    // Now fetch predictions for all vehicles found
    // Vid list
    let vid_list: Vec<String> = all_vehicles.iter().map(|v| v.vid.clone()).collect();
    let vid_chunks = vid_list.chunks(10); // API max 10
    
    let mut prediction_tasks = Vec::new();

    for chunk in vid_chunks {
        let vids_arg = chunk.join(",");
        let url = format!(
            "https://www.ctabustracker.com/bustime/api/v3/getpredictions?key={}&vid={}&format=json&unixTime=true&tmres=s",
            api_key, vids_arg
        );
        let client_clone = client.clone();
        
        prediction_tasks.push(tokio::spawn(async move {
            let resp = client_clone.get(&url).send().await?;
            let text = resp.text().await?;
            Ok::<String, reqwest::Error>(text)
        }));
    }

    let prediction_results = futures::future::join_all(prediction_tasks).await;
    let mut all_predictions: HashMap<String, Vec<Prediction>> = HashMap::new(); // vid -> predictions

    for res in prediction_results {
        match res {
            Ok(Ok(text)) => {
                match serde_json::from_str::<BustimeResponse>(&text) {
                    Ok(v) => {
                         for p in v.response.prd {
                             all_predictions.entry(p.vid.clone()).or_default().push(p);
                         }
                    }
                    Err(e) => println!("Failed to parse prediction response: {} error: {}", text, e),
                }
            }
            Ok(Err(e)) => println!("Prediction request failed: {}", e),
            Err(e) => println!("Prediction join error: {}", e),
        }
    }


    let entities = process_cta_data(gtfs, all_vehicles, all_predictions);

    Ok(FeedMessage {
        header: FeedHeader {
            gtfs_realtime_version: "2.0".to_string(),
            incrementality: None,
            timestamp: Some(std::time::SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs()),
            feed_version: None
        },
        entity: entities,
    })
}

    pub fn process_cta_data(
    gtfs: &gtfs_structures::Gtfs,
    all_vehicles: Vec<Vehicle>,
    all_predictions: HashMap<String, Vec<Prediction>>,
) -> Vec<FeedEntity> {
    let mut entities = Vec::new();

    // optimized lookup
    let mut trips_by_route: HashMap<&str, Vec<&gtfs_structures::Trip>> = HashMap::new();
    for trip in gtfs.trips.values() {
        trips_by_route.entry(&trip.route_id).or_default().push(trip);
    }

    // 1. Process Vehicles (VehiclePosition)
    for vehicle in all_vehicles {
        let trip_descriptor = match_trip(
            gtfs,
            &trips_by_route,
            &vehicle.rt,
            vehicle.stst,
            vehicle.stsd.as_deref(),
        );

        let entity = FeedEntity {
            id: format!("vp_{}", vehicle.vid),
            is_deleted: Some(false),
            trip_update: None,
            vehicle: Some(VehiclePosition {
                trip: Some(trip_descriptor),
                vehicle: Some(gtfs_realtime::VehicleDescriptor {
                    id: Some(vehicle.vid.clone()),
                    label: Some(vehicle.vid.clone()),
                    license_plate: None,
                    wheelchair_accessible: None,
                }),
                position: Some(gtfs_realtime::Position {
                    latitude: vehicle.lat as f32,
                    longitude: vehicle.lon as f32,
                    bearing: Some(vehicle.hdg as f32),
                    odometer: None,
                    speed: vehicle.spd.map(|s| s as f32 * 0.44704), // mph -> m/s
                }),
                current_stop_sequence: None,
                stop_id: None,
                current_status: None,
                timestamp: Some(
                    parse_cta_timestamp(&vehicle.tmstmp).unwrap_or(0) as u64
                ),
                congestion_level: None,
                occupancy_status: None,
                occupancy_percentage: None,
                multi_carriage_details: vec![],
            }),
            alert: None,
            shape: None,
            stop: None,
            trip_modifications: None,
        };
        entities.push(entity);
    }

    // 2. Process Predictions (TripUpdate), grouped by (vid, tatripid)
    let mut predictions_by_trip: HashMap<(String, String), Vec<Prediction>> = HashMap::new();
    for (vid, preds) in all_predictions {
        for p in preds {
            predictions_by_trip
                .entry((vid.clone(), p.tatripid.clone()))
                .or_default()
                .push(p);
        }
    }

    for ((vid, tatripid), preds) in predictions_by_trip {
        if preds.is_empty() {
            continue;
        }
        let first_p = &preds[0];
        
        // Use the first prediction's metadata to match the trip
        let trip_descriptor = match_trip(
            gtfs,
            &trips_by_route,
            &first_p.rt,
            first_p.stst,
            first_p.stsd.as_deref(),
        );

        let mut stop_time_updates = Vec::new();
        for p in preds {
            let arr_time = parse_cta_timestamp(&p.prdtm);

            if let Some(timestamp) = arr_time {
                stop_time_updates.push(gtfs_realtime::trip_update::StopTimeUpdate {
                    stop_sequence: None,
                    stop_id: Some(p.stpid.clone()),
                    arrival: Some(gtfs_realtime::trip_update::StopTimeEvent {
                        delay: None,
                        time: Some(timestamp),
                        uncertainty: None,
                        scheduled_time: None,
                    }),
                    departure: None, 
                    departure_occupancy_status: None,
                    schedule_relationship: None,
                    stop_time_properties: None,
                });
            }
        }

        let entity = FeedEntity {
            id: format!("tu_{}_{}", vid, tatripid),
            is_deleted: Some(false),
            trip_update: Some(gtfs_realtime::TripUpdate {
                trip: trip_descriptor,
                vehicle: Some(gtfs_realtime::VehicleDescriptor {
                    id: Some(vid.clone()),
                    label: Some(vid.clone()),
                    license_plate: None,
                    wheelchair_accessible: None,
                }),
                stop_time_update: stop_time_updates,
                timestamp: None,
                delay: None,
                trip_properties: None,
            }),
            vehicle: None,
            alert: None,
            shape: None,
            stop: None,
            trip_modifications: None,
        };
        entities.push(entity);
    }

    entities
}

fn match_trip(
    gtfs: &gtfs_structures::Gtfs,
    trips_by_route: &HashMap<&str, Vec<&gtfs_structures::Trip>>,
    route_id: &str,
    stst: Option<i32>,
    stsd: Option<&str>,
) -> gtfs_realtime::TripDescriptor {
    let mut trip_descriptor = gtfs_realtime::TripDescriptor {
        trip_id: None,
        route_id: Some(route_id.to_string()),
        direction_id: None,
        start_time: stst.map(|s| {
            let h = s / 3600;
            let m = (s % 3600) / 60;
            let sec = s % 60;
            format!("{:02}:{:02}:{:02}", h, m, sec)
        }),
        start_date: stsd.map(|d| d.replace("-", "")),
        schedule_relationship: None,
        modified_trip: None,
    };

    if let (Some(stst_val), Some(stsd_str)) = (stst, stsd) {
        if let Some(trips) = trips_by_route.get(route_id) {
            let date_part = chrono::NaiveDate::parse_from_str(stsd_str, "%Y-%m-%d").ok();

            if let Some(date) = date_part {
                for trip in trips {
                    if !service_runs_on_date(gtfs, &trip.service_id, date) {
                        continue;
                    }
                    if let Some(first_stop) = trip.stop_times.first() {
                        if first_stop.arrival_time == Some(stst_val as u32) {
                            trip_descriptor.trip_id = Some(trip.id.clone());
                            trip_descriptor.direction_id = trip.direction_id.map(|d| d as u32);
                            break;
                        }
                    }
                }
            }
        }
    }
    trip_descriptor
}

fn service_runs_on_date(gtfs: &gtfs_structures::Gtfs, service_id: &str, date: chrono::NaiveDate) -> bool {
    let calendar = gtfs.calendar.get(service_id);
    let calendar_dates = gtfs.calendar_dates.get(service_id);

    // Check calendar_dates for exceptions
    if let Some(dates) = calendar_dates {
        for exception in dates {
            if gtfs_date_to_chrono(exception.date) == date {
                return exception.exception_type == gtfs_structures::Exception::Added;
            }
        }
    }

    // Check calendar
    if let Some(cal) = calendar {
        if date < gtfs_date_to_chrono(cal.start_date) || date > gtfs_date_to_chrono(cal.end_date) {
            return false;
        }
        match date.weekday() {
            chrono::Weekday::Mon => cal.monday,
            chrono::Weekday::Tue => cal.tuesday,
            chrono::Weekday::Wed => cal.wednesday,
            chrono::Weekday::Thu => cal.thursday,
            chrono::Weekday::Fri => cal.friday,
            chrono::Weekday::Sat => cal.saturday,
            chrono::Weekday::Sun => cal.sunday,
        }
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_split_predictions() {
        // Mock GTFS (minimal)
        let gtfs = gtfs_structures::Gtfs {
            trips: HashMap::new(),
            calendar: HashMap::new(),
            calendar_dates: HashMap::new(),
            ..Default::default()
        };

        let vehicles: Vec<Vehicle> = vec![];

        let pred_json = r#"
        [
            {
				"tmstmp": "1769429165000",
				"typ": "A",
				"stpnm": "Michigan & E. Wacker",
				"stpid": "1121",
				"vid": "8684",
				"dstp": 5578,
				"rt": "20",
				"rtdd": "20",
				"rtdir": "Eastbound",
				"des": "Illinois Center",
				"prdtm": "1769429641000",
				"tablockid": "20 -801",
				"tatripid": "88392860", 
				"origtatripno": "273982351",
				"dly": false,
				"dyn": 0,
				"prdctdn": "6",
				"zone": "",
				"psgld": "",
				"stst": 19620,
				"stsd": "2026-01-26",
				"flagstop": 0
			},
			{
				"tmstmp": "1769429165000",
				"typ": "D",
				"stpnm": "Columbus & Randolph",
				"stpid": "8613",
				"vid": "8684",
				"dstp": 7839,
				"rt": "20",
				"rtdd": "20",
				"rtdir": "Westbound",
				"des": "Austin",
				"prdtm": "1769430313000",
				"tablockid": "20 -801",
				"tatripid": "88393004",
				"origtatripno": "273982478",
				"dly": false,
				"dyn": 0,
				"prdctdn": "18",
				"zone": "",
				"psgld": "",
				"stst": 23100,
				"stsd": "2026-01-26",
				"flagstop": 0
			}
        ]"#;

        let preds: Vec<Prediction> = serde_json::from_str(pred_json).expect("Failed to parse mock predictions");
        
        let mut predictions_map: HashMap<String, Vec<Prediction>> = HashMap::new();
        predictions_map.insert("8684".to_string(), preds);

        let entities = process_cta_data(&gtfs, vehicles, predictions_map);

        // Verification
        println!("Generated {} entities", entities.len());
        for e in &entities {
            println!("Entity ID: {}", e.id);
            if let Some(tu) = &e.trip_update {
                println!("  TU Trip ID found: {:?}", tu.trip.trip_id);
            }
        }

        // Should have 2 TripUpdate entities (one for each tatripid)
        let tu_count = entities.iter().filter(|e| e.trip_update.is_some()).count();
        assert_eq!(tu_count, 2, "Should produce 2 trip updates");
        
        let ids: Vec<&String> = entities.iter().map(|e| &e.id).collect();
        assert!(ids.contains(&&"tu_8684_88392860".to_string()));
        assert!(ids.contains(&&"tu_8684_88393004".to_string()));
    }

    #[test]
    fn test_parse_cta_timestamp_logic() {
        use chrono::TimeZone;
        use chrono_tz::America::Chicago;
        // Test unix timestamp (milliseconds)
        // 1769429020000 ms -> 1769429020 s
        assert_eq!(parse_cta_timestamp("1769429020000"), Some(1769429020));

        // Test string format with seconds
        // "20260126 06:05:30"
        let expected_dt = Chicago.ymd(2026, 1, 26).and_hms(6, 5, 30);
        let expected_ts = expected_dt.with_timezone(&chrono::Utc).timestamp();
        
        assert_eq!(parse_cta_timestamp("20260126 06:05:30"), Some(expected_ts));
        
        // Test fallback (no seconds)
        let expected_dt_nosec = Chicago.ymd(2026, 1, 26).and_hms(6, 5, 0);
        let expected_ts_nosec = expected_dt_nosec.with_timezone(&chrono::Utc).timestamp();
        assert_eq!(parse_cta_timestamp("20260126 06:05"), Some(expected_ts_nosec));
        
        // Test invalid
        assert_eq!(parse_cta_timestamp("invalid"), None);
    }
}

// Convert civil dates only; retain the existing Chrono timezone arithmetic.
fn gtfs_date_to_chrono(date: jiff::civil::Date) -> chrono::NaiveDate {
    chrono::NaiveDate::from_ymd_opt(i32::from(date.year()), date.month() as u32, date.day() as u32)
        .expect("Jiff civil date is representable in Chrono")
}

#[cfg(test)]
mod gtfs_calendar_tests {
    use super::*;
    use gtfs_structures::{Calendar, CalendarDate, Exception, Gtfs};
    use jiff::civil::Date;

    #[test]
    fn calendar_bounds_and_exceptions_use_civil_dates() {
        let mut gtfs = Gtfs::default();
        let id = "service".to_string();
        let first = Date::new(2028, 2, 28).unwrap();
        let leap = Date::new(2028, 2, 29).unwrap();
        let last = Date::new(2028, 3, 1).unwrap();
        let extra = Date::new(2028, 3, 2).unwrap();
        gtfs.calendar.insert(id.clone(), Calendar { id: id.clone(), start_date: first, end_date: last, monday: true, tuesday: true, wednesday: true, thursday: false, friday: false, saturday: false, sunday: false });
        gtfs.calendar_dates.insert(id.clone(), vec![CalendarDate { service_id: id.clone(), date: leap, exception_type: Exception::Deleted }, CalendarDate { service_id: id.clone(), date: extra, exception_type: Exception::Added }]);
        assert!(service_runs_on_date(&gtfs, &id, gtfs_date_to_chrono(first)));
        assert!(!service_runs_on_date(&gtfs, &id, gtfs_date_to_chrono(leap)));
        assert!(service_runs_on_date(&gtfs, &id, gtfs_date_to_chrono(last)));
        assert!(service_runs_on_date(&gtfs, &id, gtfs_date_to_chrono(extra)));
        assert!(!service_runs_on_date(&gtfs, &id, chrono::NaiveDate::from_ymd_opt(2028, 3, 3).unwrap()));
    }
}
