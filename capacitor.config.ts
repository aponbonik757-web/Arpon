const config = {
  appId: 'com.blockops.voxelwarfare',
  appName: 'BlockOps',
  webDir: 'dist',
  bundledWebRuntime: false,
  server: {
    // HTTP + cleartext enabled so Android APK can connect directly to LAN / Hotspot ws://192.168.x.x:3000/ws
    androidScheme: 'http',
    cleartext: true,
  },
  android: {
    allowMixedContent: true,
    backgroundColor: '#0b0f17',
    captureInput: true,
    webContentsDebuggingEnabled: false,
  },
};

export default config;
