package com.booxkosync.bridge.tailnet

import android.content.Context
import android.content.Intent
import android.content.pm.ActivityInfo
import android.content.pm.PackageManager
import android.content.pm.ResolveInfo
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import android.os.Build
import com.booxkosync.bridge.domain.TailscaleConnectRequestResult
import com.booxkosync.bridge.domain.TailscaleIntentContract
import com.booxkosync.bridge.domain.TailscaleTunnelRequester
import com.booxkosync.bridge.domain.VpnTransportState

/**
 * Android platform adapter for inspecting VPN transport state and dispatching
 * the verified Tailscale Android connect broadcast intent (`com.tailscale.ipn.CONNECT_VPN`
 * -> `com.tailscale.ipn.IPNReceiver`).
 *
 * Requires `<queries>` entries in `AndroidManifest.xml` for `com.tailscale.ipn`
 * so `PackageManager` can resolve the exported receiver on Android 11+ (API 30+).
 */
class AndroidTailscaleTunnelRequester(
    context: Context
) : TailscaleTunnelRequester {

    private val appContext: Context = context.applicationContext

    override fun currentVpnTransportState(): VpnTransportState {
        return try {
            val cm = appContext.getSystemService(ConnectivityManager::class.java)
                ?: return VpnTransportState.UNKNOWN
            val activeNetwork = cm.activeNetwork ?: return VpnTransportState.INACTIVE
            val capabilities = cm.getNetworkCapabilities(activeNetwork)
                ?: return VpnTransportState.UNKNOWN
            if (capabilities.hasTransport(NetworkCapabilities.TRANSPORT_VPN)) {
                VpnTransportState.ACTIVE
            } else {
                VpnTransportState.INACTIVE
            }
        } catch (_: SecurityException) {
            VpnTransportState.UNKNOWN
        } catch (_: Exception) {
            VpnTransportState.UNKNOWN
        }
    }

    override fun requestConnect(): TailscaleConnectRequestResult {
        val pm = appContext.packageManager
        val queryIntent = Intent(TailscaleIntentContract.ACTION_CONNECT_VPN)
            .setPackage(TailscaleIntentContract.PACKAGE_NAME)

        val matchingReceivers = queryExportedReceivers(pm, queryIntent)
        val targetReceiver = matchingReceivers.firstOrNull {
            it.name == TailscaleIntentContract.RECEIVER_CLASS_NAME
        } ?: matchingReceivers.firstOrNull()

        if (targetReceiver == null) {
            return if (!isPackageInstalled(pm, TailscaleIntentContract.PACKAGE_NAME)) {
                TailscaleConnectRequestResult.AppNotInstalled(
                    "Tailscale Android app (${TailscaleIntentContract.PACKAGE_NAME}) is not installed"
                )
            } else {
                TailscaleConnectRequestResult.DispatchFailed(
                    "Tailscale Android app (${TailscaleIntentContract.PACKAGE_NAME}) has no exported " +
                        "broadcast receiver for ${TailscaleIntentContract.ACTION_CONNECT_VPN}"
                )
            }
        }

        val explicitIntent = Intent(TailscaleIntentContract.ACTION_CONNECT_VPN).apply {
            setClassName(targetReceiver.packageName, targetReceiver.name)
            addFlags(Intent.FLAG_INCLUDE_STOPPED_PACKAGES)
        }

        return try {
            appContext.sendBroadcast(explicitIntent)
            TailscaleConnectRequestResult.Requested
        } catch (e: Exception) {
            TailscaleConnectRequestResult.DispatchFailed(
                "Failed to send ${TailscaleIntentContract.ACTION_CONNECT_VPN} broadcast to " +
                    "${targetReceiver.packageName}/${targetReceiver.name}: " +
                    (e.message ?: e.javaClass.simpleName)
            )
        }
    }

    private fun queryExportedReceivers(pm: PackageManager, intent: Intent): List<ActivityInfo> {
        val resolved: List<ResolveInfo> = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            pm.queryBroadcastReceivers(intent, PackageManager.ResolveInfoFlags.of(0L))
        } else {
            @Suppress("DEPRECATION")
            pm.queryBroadcastReceivers(intent, 0)
        }
        return resolved.mapNotNull { info ->
            val ai = info.activityInfo ?: return@mapNotNull null
            if (ai.packageName == TailscaleIntentContract.PACKAGE_NAME && ai.exported) ai else null
        }
    }

    private fun isPackageInstalled(pm: PackageManager, packageName: String): Boolean {
        return try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                pm.getPackageInfo(packageName, PackageManager.PackageInfoFlags.of(0L))
            } else {
                @Suppress("DEPRECATION")
                pm.getPackageInfo(packageName, 0)
            }
            true
        } catch (_: PackageManager.NameNotFoundException) {
            false
        }
    }
}
