# Ring Plugin for Scrypted

The Ring Plugin bridges compatible Ring Cameras in Scrypted to HomeKit.

## Notes

This fork provides a single video-only **Motion and Snapshots** stream for
Scrypted Rebroadcast. Set it as the default and prebuffered stream and point
Frigate at its RTSP URL. Opening the feed uses Ring snapshots and published
recordings. The fork has no camera Live View or two-way audio path.

Every 30 seconds it checks Ring history for motion and doorbell clips. Frigate
receives each clip at playback time, after Ring publishes it. On startup the
reader checks the past 30 minutes. Completed archive IDs are stored per camera.
Current snapshot requests and next-image checks continue during playback.
Available snapshot archive segments also enter the queue. Ring may deny access
to the historical snapshot endpoint even when current JPEGs are available.

A single 1280×720 H.264 encoder emits ten frames per second across source
changes. The last decoded still fills idle time. The stream starts black until
the first media arrives.

## Supported Devices

### Cameras
- Ring Video Doorbell Wired, Pro, Pro 2, 4, 3, 2nd Gen
- Ring Floodlight Cam Wired Plus
- Ring Floodlight Cam Wired Pro
- Ring Spotlight Cam (Wired and Battery)
- Ring Indoor Cam
- Ring Stick-Up Cam (Wired and Battery)

### Other Devices
- Security Panel
- Location Modes
- Contact Sensor
- Retrofit Alarm Zones
- Tilt Sensor
- Glassbreak Sensor
- Motion Sensor
- Outdoor Motion Sensor
- Flood / Freeze Sensor
- Water Sensor
- Mailbox Sensor
- Smart Locks
- Ring Smart Lights (Flood/Path/Step/Spot Lights, Bulbs, Transformer)
- Lights, Switches & Outlets

## Problems and Solutions

### Motion and Doorbell Events are not delivered.

See the [Ring Notification Troubleshooting](https://github.com/dgreif/ring/wiki/Notification-Troubleshooting) guide and clear all devices.
