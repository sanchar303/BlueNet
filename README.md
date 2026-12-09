# BlueNet

BlueNet is an Android Bluetooth LE mesh-sharing app. Devices discover nearby peers and exchange the app's local database and shared files over Bluetooth. Android 10 (API 29) and newer can use L2CAP CoC; the app also includes a GATT fallback.

## Requirements

- Android 8.0 (API 26) or newer
- A device with Bluetooth Low Energy support
- Bluetooth permissions on Android 12+; location permission and enabled location services may also be required on older Android versions

## Build an APK with GitHub Actions

1. Push this repository to the `main` or `master` branch, or open **Actions → Build BlueNet Android APK → Run workflow**.
2. Open the completed workflow run.
3. Download the **BlueNet-APK** artifact and extract `BlueNet.apk`.

The workflow builds and signs a debug APK for testing. It is not a Play Store release-signing configuration.
