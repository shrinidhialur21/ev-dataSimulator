/**
 * EV Vehicle Data Simulator — RJ09GE9007
 * Uses exact field names from the real trip CSV.
 * Publishes to Kafka topic: ev_vehicle_data
 *
 * Install: npm install kafkajs
 * Run:     node simulator.js
 */

const { Kafka } = require("kafkajs");
const {dotenv} = require('dotenv');
dotenv.config();

// ─────────────────────────────────────────────
// CONFIG — update before deploying on Condense
// ─────────────────────────────────────────────
const KAFKA_BROKER        = process.env.KAFKA_BROKER; // replace with your Condense broker URL
const TOPIC               =  process.env.KAFKA_TOPIC; //"ev_vehicle_data";
const PUBLISH_INTERVAL_MS = process.env.PUBLISH_INTERVAL_MS || 5000;           // every 5 seconds

// ─────────────────────────────────────────────
// ANOMALY INJECTION — flip to true to test alerts
// ─────────────────────────────────────────────
const INJECT_OVERSPEED          = false; // speed > 80 kmh
const INJECT_HARSH_BRAKE        = false; // is_harsh_brake = 1
const INJECT_HARSH_ACCELERATION = false; // is_harsh_acceleration = 1
const INJECT_BMS_FAULT          = false; // BMS1_FaultLevel > 0
const INJECT_MCU_FAULT          = false; // MCU_FaultLevel > 0
const INJECT_HIGH_CELL_TEMP     = false; // BMS8_MaxTemp_Cell > 45°C
const INJECT_LOW_SOC            = false; // SOC_stateofcharge < 20%

// ─────────────────────────────────────────────
// HELPERS
// ─────────────────────────────────────────────
function sine(base, variation, t, period = 60) {
  return base + variation * Math.sin((2 * Math.PI * t) / period);
}

function rand(min, max) {
  return Math.random() * (max - min) + min;
}

function round(val, decimals = 1) {
  return parseFloat(val.toFixed(decimals));
}

function gpsLatitude(t) {
  // Real trip range: 25.585 → 25.759
  return round(25.585 + (t % 300) * 0.00058, 6);
}

function gpsLongitude(t) {
  // Real trip range: 74.594 → 74.631
  return round(74.594 + (t % 300) * 0.000123, 6);
}

// ─────────────────────────────────────────────
// PAYLOAD BUILDER
// All field names match the CSV headers exactly
// ─────────────────────────────────────────────
let messageCount = 0;

function buildPayload(t) {
  messageCount++;

  // Cycle through: driving → slowing → idle
  const phase = Math.floor(t / 120) % 3;
  const Vehicle_WorkSt = phase < 2 ? "Ready-Green" : "Init";

  // Speed — real data: 0–60 kmh
  let speed = phase === 0
    ? Math.max(0, round(sine(45, 20, t, 40)))
    : phase === 1
    ? Math.max(0, round(sine(15, 12, t, 20)))
    : 0;

  if (INJECT_OVERSPEED) speed = round(rand(82, 95));

  // SOC — real data: 75 → 70 over ~52 min trip
  let SOC_stateofcharge = Math.max(0, round(75 - t * 0.008));
  if (INJECT_LOW_SOC) SOC_stateofcharge = round(rand(10, 18));

  // Odometer — real data started at 9706 km
  const mileage = round(9706 + t * 0.012, 1);

  // Residual range — real data: 226 → 211 km
  const Vehicle_ResidualMileage = Math.max(0, round(226 - t * 0.042));

  // Battery — real data: Volt 631–638, Curr 0–145 A
  const BMS1_BattVolt = round(sine(635, 4, t, 45));
  const BMS1_BattCurr = speed > 0 ? round(sine(80, 60, t, 30)) : round(rand(0, 15));

  // Energy — real data: 9623.6 kWh total
  const device_electricity_consumption_total = round(9623.6 + t * 0.001, 1);

  // Cell temperature — real data: 30–31°C
  let BMS8_MaxTemp_Cell = round(sine(30.5, 1, t, 90));
  if (INJECT_HIGH_CELL_TEMP) BMS8_MaxTemp_Cell = round(rand(46, 52));

  // Fault levels — 0 = no fault
  let MCU_FaultLevel  = 0;
  let BMS1_FaultLevel = 0;
  if (INJECT_MCU_FAULT)  MCU_FaultLevel  = Math.random() > 0.5 ? 1 : 2;
  if (INJECT_BMS_FAULT)  BMS1_FaultLevel = Math.random() > 0.5 ? 1 : 2;

  // Driver behaviour
  let is_harsh_brake        = 0;
  let is_harsh_acceleration = 0;
  let speeding_alarm_trigger = round(sine(55, 8, t, 50));

  if (INJECT_HARSH_BRAKE)        is_harsh_brake = 1;
  if (INJECT_HARSH_ACCELERATION) is_harsh_acceleration = 1;
  if (INJECT_OVERSPEED)          speeding_alarm_trigger = round(rand(82, 95));

  const VCU_ACCPedualPct = speed > 0 ? round(rand(0, 20), 1) : 0;

  return {
    // Trip / Vehicle Identity
    trip_id:        "trip_RJ09GE9007_simulated",
    vehicle:        "RJ09GE9007",
    start_ist:      new Date(Date.now() - t * 1000).toISOString().replace("T", " ").substring(0, 19),
    end_ist:        null,
    end_reason:     null,
    start_location: "Sakriyakhera",
    end_location:   null,

    // Timestamp
    Timestamp_Local: new Date().toISOString().replace("T", " ").substring(0, 19),

    // GPS
    GPS_Latitude:  gpsLatitude(t),
    GPS_Longitude: gpsLongitude(t),
    GPS_Speed:     speed,

    // Speed & Distance
    speed:   speed,
    mileage: mileage,

    // Battery / BMS
    SOC_stateofcharge:                    SOC_stateofcharge,
    device_electricity_consumption_total: device_electricity_consumption_total,
    BMS1_BattVolt:                        BMS1_BattVolt,
    BMS1_BattCurr:                        BMS1_BattCurr,
    BMS8_MaxTemp_Cell:                    BMS8_MaxTemp_Cell,

    // Charging
    BMS15_ChrgSts:        0,      // 0 = not charging (driving)
    ChargingAmount_Total: 14683,

    // Vehicle State
    Vehicle_WorkSt:          Vehicle_WorkSt,
    Vehicle_ResidualMileage: Vehicle_ResidualMileage,
    Vehicle_WarningLevel:    0,

    // Fault Levels
    MCU_FaultLevel:  MCU_FaultLevel,
    BMS1_FaultLevel: BMS1_FaultLevel,

    // Driver Behaviour & Alarms
    is_harsh_brake:         is_harsh_brake,
    is_harsh_acceleration:  is_harsh_acceleration,
    speeding_alarm_trigger: speeding_alarm_trigger,
    VCU_ACCPedualPct:       VCU_ACCPedualPct,

    // Gear & extras
    gear_source: speed > 0 ? "1-Driver" : "",
    In0169:      30,
  };
}

// ─────────────────────────────────────────────
// MAIN
// ─────────────────────────────────────────────
async function main() {
  const kafka = new Kafka({
    clientId: "ev-simulator",
    brokers:  [KAFKA_BROKER],
  });

  const producer = kafka.producer();
  await producer.connect();

  console.log(`[EV Simulator] Connected to Kafka`);
  console.log(`[EV Simulator] Publishing to '${TOPIC}' every ${PUBLISH_INTERVAL_MS / 1000}s`);
  console.log(`[EV Simulator] Vehicle: RJ09GE9007\n`);

  let t = 0;

  setInterval(async () => {
    const payload = buildPayload(t);

    await producer.send({
      topic:    TOPIC,
      messages: [{ value: JSON.stringify(payload) }],
    });

    console.log(
      `[msg #${messageCount}] ${payload.Timestamp_Local}` +
      ` | speed=${payload.speed} kmh` +
      ` | SOC=${payload.SOC_stateofcharge}%` +
      ` | BattVolt=${payload.BMS1_BattVolt}V` +
      ` | CellTemp=${payload.BMS8_MaxTemp_Cell}°C` +
      ` | WorkSt=${payload.Vehicle_WorkSt}`
    );

    t += PUBLISH_INTERVAL_MS / 1000;
  }, PUBLISH_INTERVAL_MS);
}

main().catch((err) => {
  console.error("[EV Simulator] Fatal error:", err);
  process.exit(1);
});