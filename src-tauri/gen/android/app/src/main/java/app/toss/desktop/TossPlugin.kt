package app.toss.desktop

import android.app.Activity
import android.content.ClipData
import android.content.ContentValues
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.provider.MediaStore
import android.webkit.MimeTypeMap
import androidx.core.content.FileProvider
import app.tauri.annotation.Command
import app.tauri.annotation.InvokeArg
import app.tauri.annotation.TauriPlugin
import app.tauri.plugin.Invoke
import app.tauri.plugin.JSObject
import app.tauri.plugin.Plugin
import java.io.File
import java.io.FileInputStream

@InvokeArg
class PublishArgs {
  lateinit var path: String
  lateinit var relativePath: String
  lateinit var displayName: String
}

@InvokeArg
class OpenArgs {
  lateinit var path: String
  var uri: String? = null
}

@InvokeArg
class ServiceArgs {
  var title: String? = null
  var text: String? = null
}

/**
 * Makes Toss a proper phone app:
 * - Received files are copied into the public `Download/Toss/...` folder through MediaStore,
 *   so the phone's Files, Gallery and other apps can see and open them.
 * - The app's Open button launches the right viewer app for the file type.
 * - Runs the foreground transfer service while receiving.
 */
@TauriPlugin
class TossPlugin(private val activity: Activity) : Plugin(activity) {

  @Command
  fun publishToDownloads(invoke: Invoke) {
    val args = invoke.parseArgs(PublishArgs::class.java)
    Thread {
      try {
        val source = File(args.path)
        if (!source.isFile) {
          invoke.reject("File not found")
          return@Thread
        }
        val result = publish(source, args.relativePath, args.displayName)
        invoke.resolve(result)
      } catch (e: Exception) {
        invoke.reject(e.message ?: "Could not save file to Downloads", e)
      }
    }.start()
  }

  @Command
  fun openPath(invoke: Invoke) {
    val args = invoke.parseArgs(OpenArgs::class.java)
    try {
      val intent = buildOpenIntent(args)
      if (intent == null) {
        invoke.reject("File not found")
        return
      }
      activity.startActivity(intent)
      invoke.resolve()
    } catch (e: Exception) {
      invoke.reject(e.message ?: "No app on this phone can open this file", e)
    }
  }

  @Command
  fun startTransferService(invoke: Invoke) {
    val args = invoke.parseArgs(ServiceArgs::class.java)
    runCatching {
      TossTransferService.start(
        activity.applicationContext,
        args.title ?: "Toss",
        args.text ?: "Receiving files…",
      )
    }
    invoke.resolve()
  }

  @Command
  fun stopTransferService(invoke: Invoke) {
    runCatching { TossTransferService.stop(activity.applicationContext) }
    invoke.resolve()
  }

  private fun publish(source: File, relativePath: String, displayName: String): JSObject {
    val result = JSObject()
    val downloads = Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS)
    val downloadsPath = downloads.canonicalPath + File.separator
    val sourcePath = source.canonicalPath

    // The file is already inside public Downloads (devices that allow direct writes):
    // only register it with the media scanner.
    if (sourcePath.startsWith(downloadsPath)) {
      TossTransferService.scanReceivedFile(activity, sourcePath)
      result.put("uri", "")
      result.put("savedPath", sourcePath)
      result.put("copied", false)
      return result
    }

    val relDir = relativePath.trim('/').ifEmpty { "Toss" }

    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
      val resolver = activity.contentResolver
      val collection = MediaStore.Downloads.EXTERNAL_CONTENT_URI
      val uniqueName = uniqueDisplayName(resolver, relDir, displayName)
      val values = ContentValues().apply {
        put(MediaStore.Downloads.DISPLAY_NAME, uniqueName)
        put(MediaStore.Downloads.MIME_TYPE, mimeFor(uniqueName))
        put(MediaStore.Downloads.RELATIVE_PATH, "${Environment.DIRECTORY_DOWNLOADS}/$relDir")
        put(MediaStore.Downloads.IS_PENDING, 1)
      }
      val uri = resolver.insert(collection, values)
        ?: throw IllegalStateException("MediaStore insert failed")
      try {
        val out = resolver.openOutputStream(uri)
          ?: throw IllegalStateException("MediaStore open failed")
        out.use { output ->
          FileInputStream(source).use { input -> input.copyTo(output) }
        }
        val done = ContentValues().apply { put(MediaStore.Downloads.IS_PENDING, 0) }
        resolver.update(uri, done, null, null)
      } catch (e: Exception) {
        runCatching { resolver.delete(uri, null, null) }
        throw e
      }
      result.put("uri", uri.toString())
      result.put("savedPath", File(File(downloads, relDir), uniqueName).absolutePath)
      result.put("copied", true)
      return result
    }

    // Android 7-9: plain public file + media scan.
    val dir = File(downloads, relDir)
    if (!dir.exists() && !dir.mkdirs()) {
      throw IllegalStateException("Could not create Downloads folder")
    }
    val target = uniqueFile(dir, displayName)
    target.outputStream().use { output ->
      FileInputStream(source).use { input -> input.copyTo(output) }
    }
    TossTransferService.scanReceivedFile(activity, target.absolutePath)
    result.put("uri", "")
    result.put("savedPath", target.absolutePath)
    result.put("copied", true)
    return result
  }

  private fun buildOpenIntent(args: OpenArgs): Intent? {
    val path = args.path
    val file = File(path)

    val cached = args.uri?.trim().orEmpty()
    if (cached.isNotEmpty() && !file.exists()) {
      return viewIntent(Uri.parse(cached), mimeFor(path.substringAfterLast('/')))
    }
    if (file.isDirectory) {
      return folderIntent(path)
    }
    if (file.isFile) {
      val uri = FileProvider.getUriForFile(
        activity,
        "${activity.packageName}.fileprovider",
        file,
      )
      return viewIntent(uri, mimeFor(file.name))
    }
    // Original was moved to public Downloads: open the published copy.
    val published = findInDownloads(file.name)
    if (published != null) {
      return viewIntent(published, mimeFor(file.name))
    }
    // It may be a folder path that no longer exists locally: still try Downloads/Files.
    return folderIntent(path)
  }

  private fun viewIntent(uri: Uri, mime: String): Intent {
    val intent = Intent(Intent.ACTION_VIEW).apply {
      setDataAndType(uri, mime)
      clipData = ClipData.newRawUri("", uri)
      addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
      addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
      addFlags(Intent.FLAG_GRANT_WRITE_URI_PERMISSION)
    }
    return intent
  }

  private fun folderIntent(path: String): Intent {
    val normalized = path.replace('\\', '/')
    val marker = "/Download/"
    val idx = normalized.indexOf(marker)
    val rel = when {
      idx >= 0 -> normalized.substring(idx + marker.length).trim('/')
      normalized.contains("Toss") -> normalized.substringAfter("Toss").trim('/').let {
        if (it.isEmpty()) "" else "Toss/$it"
      }
      else -> "Toss"
    }
    val docId = "primary:Download" + if (rel.isNotEmpty()) "/$rel" else ""
    val uri = Uri.parse(
      "content://com.android.externalstorage.documents/document/" + Uri.encode(docId),
    )
    return Intent(Intent.ACTION_VIEW).apply {
      setDataAndType(uri, "vnd.android.document/directory")
      addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
      addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
    }
  }

  private fun uniqueDisplayName(
    resolver: android.content.ContentResolver,
    relDir: String,
    displayName: String,
  ): String {
    val relPath = "${Environment.DIRECTORY_DOWNLOADS}/$relDir/"
    val dot = displayName.lastIndexOf('.')
    val base = if (dot > 0) displayName.substring(0, dot) else displayName
    val ext = if (dot > 0) displayName.substring(dot) else ""
    var candidate = displayName
    var counter = 1
    while (downloadsNameExists(resolver, relPath, candidate)) {
      candidate = "$base ($counter)$ext"
      counter++
    }
    return candidate
  }

  private fun downloadsNameExists(
    resolver: android.content.ContentResolver,
    relPath: String,
    displayName: String,
  ): Boolean {
    val projection = arrayOf(MediaStore.Downloads._ID)
    val selection =
      "${MediaStore.Downloads.DISPLAY_NAME} = ? AND ${MediaStore.Downloads.RELATIVE_PATH} = ?"
    runCatching {
      resolver.query(
        MediaStore.Downloads.EXTERNAL_CONTENT_URI,
        projection,
        selection,
        arrayOf(displayName, relPath),
        null,
      )?.use { cursor ->
        if (cursor.moveToFirst()) return true
      }
    }
    return false
  }

  private fun uniqueFile(dir: File, displayName: String): File {
    var candidate = File(dir, displayName)
    if (!candidate.exists()) return candidate
    val dot = displayName.lastIndexOf('.')
    val base = if (dot > 0) displayName.substring(0, dot) else displayName
    val ext = if (dot > 0) displayName.substring(dot) else ""
    var counter = 1
    while (candidate.exists()) {
      candidate = File(dir, "$base ($counter)$ext")
      counter++
    }
    return candidate
  }

  private fun findInDownloads(displayName: String): Uri? {
    if (Build.VERSION.SDK_INT < Build.VERSION_CODES.Q) return null
    val base = displayName.substringBeforeLast('.', displayName)
    runCatching {
      val resolver = activity.contentResolver
      val selection =
        "${MediaStore.Downloads.DISPLAY_NAME} = ? OR ${MediaStore.Downloads.DISPLAY_NAME} LIKE ?"
      val args = arrayOf(displayName, "$base (%)." + displayName.substringAfterLast('.', ""))
      resolver.query(
        MediaStore.Downloads.EXTERNAL_CONTENT_URI,
        arrayOf(MediaStore.Downloads._ID),
        selection,
        args,
        "${MediaStore.Downloads.DATE_ADDED} DESC",
      )?.use { cursor ->
        if (cursor.moveToFirst()) {
          val id = cursor.getLong(0)
          return Uri.withAppendedPath(MediaStore.Downloads.EXTERNAL_CONTENT_URI, id.toString())
        }
      }
    }
    // Simpler exact-name lookup in case the LIKE pattern was malformed.
    runCatching {
      val resolver = activity.contentResolver
      resolver.query(
        MediaStore.Downloads.EXTERNAL_CONTENT_URI,
        arrayOf(MediaStore.Downloads._ID),
        "${MediaStore.Downloads.DISPLAY_NAME} = ?",
        arrayOf(displayName),
        "${MediaStore.Downloads.DATE_ADDED} DESC",
      )?.use { cursor ->
        if (cursor.moveToFirst()) {
          val id = cursor.getLong(0)
          return Uri.withAppendedPath(MediaStore.Downloads.EXTERNAL_CONTENT_URI, id.toString())
        }
      }
    }
    return null
  }

  private fun mimeFor(name: String): String {
    val ext = name.substringAfterLast('.', "").lowercase()
    if (ext.isEmpty()) return "*/*"
    return MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext) ?: "*/*"
  }
}
