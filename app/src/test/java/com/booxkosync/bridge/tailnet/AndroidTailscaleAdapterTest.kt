package com.booxkosync.bridge.tailnet

import android.content.ComponentName
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.ActivityInfo
import android.content.pm.PackageInfo
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import com.booxkosync.bridge.domain.TailscaleConnectRequestResult
import com.booxkosync.bridge.domain.TailscaleIntentContract
import com.booxkosync.bridge.domain.VpnTransportState
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config
import org.robolectric.shadows.ShadowNetworkCapabilities

/**
 * Real Android adapter tests (Robolectric SDK 33) verifying Tailscale package
 * resolution, explicit `com.tailscale.ipn.CONNECT_VPN` broadcast dispatch,
 * missing-app error handling, and `ConnectivityManager` VPN transport detection.
 */
@RunWith(RobolectricTestRunner::class)
@Config(sdk = [33])
class AndroidTailscaleAdapterTest {

    @Test
    fun failsExplicitlyWithAppNotInstalledWhenTailscalePackageIsAbsent() {
        val app = RuntimeEnvironment.getApplication()
        val requester = AndroidTailscaleTunnelRequester(app)

        val result = requester.requestConnect()
        assertTrue("expected AppNotInstalled, got $result", result is TailscaleConnectRequestResult.AppNotInstalled)
        assertTrue((result as TailscaleConnectRequestResult.AppNotInstalled).reason.contains(TailscaleIntentContract.PACKAGE_NAME))
        assertTrue("must not fire broadcast when Tailscale is missing", shadowOf(app).broadcastIntents.isEmpty())
    }

    @Test
    fun failsExplicitlyWhenTailscalePackageLacksExportedConnectReceiver() {
        val app = RuntimeEnvironment.getApplication()
        val shadowPm = shadowOf(app.packageManager)

        val pkgInfo = PackageInfo().apply {
            packageName = TailscaleIntentContract.PACKAGE_NAME
        }
        shadowPm.installPackage(pkgInfo)

        val receiverComponent = ComponentName(
            TailscaleIntentContract.PACKAGE_NAME,
            TailscaleIntentContract.RECEIVER_CLASS_NAME
        )
        val nonExportedInfo = ActivityInfo().apply {
            packageName = TailscaleIntentContract.PACKAGE_NAME
            name = TailscaleIntentContract.RECEIVER_CLASS_NAME
            exported = false
        }
        shadowPm.addOrUpdateReceiver(nonExportedInfo)
        shadowPm.addIntentFilterForReceiver(
            receiverComponent,
            IntentFilter(TailscaleIntentContract.ACTION_CONNECT_VPN)
        )

        val requester = AndroidTailscaleTunnelRequester(app)
        val result = requester.requestConnect()
        assertTrue("expected DispatchFailed, got $result", result is TailscaleConnectRequestResult.DispatchFailed)
        assertTrue((result as TailscaleConnectRequestResult.DispatchFailed).reason.contains(TailscaleIntentContract.ACTION_CONNECT_VPN))
        assertTrue(shadowOf(app).broadcastIntents.isEmpty())
    }

    @Test
    fun broadcastsExactExplicitConnectIntentToExportedIpnReceiverWhenInstalled() {
        val app = RuntimeEnvironment.getApplication()
        val shadowPm = shadowOf(app.packageManager)

        val pkgInfo = PackageInfo().apply {
            packageName = TailscaleIntentContract.PACKAGE_NAME
        }
        shadowPm.installPackage(pkgInfo)

        val receiverComponent = ComponentName(
            TailscaleIntentContract.PACKAGE_NAME,
            TailscaleIntentContract.RECEIVER_CLASS_NAME
        )
        val exportedInfo = ActivityInfo().apply {
            packageName = TailscaleIntentContract.PACKAGE_NAME
            name = TailscaleIntentContract.RECEIVER_CLASS_NAME
            exported = true
        }
        shadowPm.addOrUpdateReceiver(exportedInfo)
        shadowPm.addIntentFilterForReceiver(
            receiverComponent,
            IntentFilter(TailscaleIntentContract.ACTION_CONNECT_VPN)
        )

        val requester = AndroidTailscaleTunnelRequester(app)
        val result = requester.requestConnect()
        assertEquals(TailscaleConnectRequestResult.Requested, result)

        val broadcasts = shadowOf(app).broadcastIntents
        assertEquals(1, broadcasts.size)
        val sent = broadcasts.single()
        assertEquals(TailscaleIntentContract.ACTION_CONNECT_VPN, sent.action)
        assertEquals(receiverComponent, sent.component)
        assertTrue(
            "must include FLAG_INCLUDE_STOPPED_PACKAGES",
            (sent.flags and Intent.FLAG_INCLUDE_STOPPED_PACKAGES) != 0
        )
    }

    @Test
    fun reportsVpnTransportStateFromConnectivityManagerActiveNetwork() {
        val app = RuntimeEnvironment.getApplication()
        val cm = app.getSystemService(ConnectivityManager::class.java)!!
        val shadowCm = shadowOf(cm)
        val activeNetwork = cm.activeNetwork!!
        val requester = AndroidTailscaleTunnelRequester(app)

        // Wi-Fi only (no VPN transport) -> INACTIVE
        val wifiCaps = ShadowNetworkCapabilities.newInstance()
        shadowOf(wifiCaps).addTransportType(NetworkCapabilities.TRANSPORT_WIFI)
        shadowCm.setNetworkCapabilities(activeNetwork, wifiCaps)
        assertEquals(VpnTransportState.INACTIVE, requester.currentVpnTransportState())

        // VPN transport active -> ACTIVE
        val vpnCaps = ShadowNetworkCapabilities.newInstance()
        shadowOf(vpnCaps).addTransportType(NetworkCapabilities.TRANSPORT_WIFI)
        shadowOf(vpnCaps).addTransportType(NetworkCapabilities.TRANSPORT_VPN)
        shadowCm.setNetworkCapabilities(activeNetwork, vpnCaps)
        assertEquals(VpnTransportState.ACTIVE, requester.currentVpnTransportState())

        // No active network -> INACTIVE
        shadowCm.setDefaultNetworkActive(false)
        shadowCm.setActiveNetworkInfo(null)
        shadowCm.clearAllNetworks()
        assertEquals(VpnTransportState.INACTIVE, requester.currentVpnTransportState())
    }
}
