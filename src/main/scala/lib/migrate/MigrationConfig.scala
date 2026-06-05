package lib.migrate

import java.nio.file.{Files, Paths}
import scala.io.Source
import scala.util.matching.Regex

object MigrationConfig {
  def load(): MigrationConfig = {
    val platform = sys.env.getOrElse("MIGRATE_PLATFORM", "local")
    val configPath = sys.env.getOrElse("MIGRATE_CONFIG", "config/migration.yml")
    MigrationConfigLoader.load(configPath, platform)
  }
}

final class MigrationConfig(
  val paths: PathProvider,
  val secrets: SecretsProvider,
  val widgets: WidgetProvider,
  val display: DisplayAdapter.type,
  val fs: FsProvider
) {
  def path(key: String): String = paths.get(key)
}

object MigrationConfigLoader {
  private val kvPat: Regex = """^\s*([^:#]+):\s*"?([^"#\n]+)"?\s*$""".r

  def load(path: String, platform: String): MigrationConfig = {
    val text = if (Files.exists(Paths.get(path))) Source.fromFile(path).getLines().mkString("\n") else ""
    val envSection = extractSection(text, "environments", platform)
    val pathMap = parseFlatMap(envSection)
    val workDir = sys.env.getOrElse("BH_MIGRATE_WORK_DIR", "/tmp/bh_migrate_work")
    new MigrationConfig(
      new YamlPathProvider(pathMap, platform),
      new EnvSecretsProvider(Map.empty),
      new EnvWidgetProvider(widgetDefaults(text)),
      DisplayAdapter,
      new LocalFsProvider(workDir, platform)
    )
  }

  private def extractSection(yaml: String, section: String, sub: String): String = {
    val lines = yaml.split("\n")
    var inSection = false
    var inSub = sub == null || sub.isEmpty
    val buf = new StringBuilder
    for (line <- lines) {
      val trimmed = line.trim
      if (trimmed.startsWith(section + ":")) {
        inSection = true
        inSub = sub == null || sub.isEmpty
      } else if (inSection && sub != null && sub.nonEmpty && trimmed.startsWith(sub + ":")) {
        inSub = true
      } else if (inSection && inSub && trimmed.contains(":") && line.startsWith(" ") && !trimmed.startsWith(sub + ":")) {
        buf.append(trimmed).append("\n")
      } else if (inSection && sub != null && sub.nonEmpty && trimmed.endsWith(":") && line.startsWith("  ") && !line.startsWith("    ") && !trimmed.startsWith(sub + ":")) {
        inSub = false
      } else if (inSection && trimmed.matches("^[a-zA-Z].*") && !line.startsWith(" ")) {
        inSection = false
        inSub = false
      }
    }
    buf.toString
  }

  private def widgetDefaults(yaml: String): Map[String, String] = {
    val lines = yaml.split("\n")
    var inWidgets = false
    var current: String = null
    val defaults = scala.collection.mutable.Map.empty[String, String]
    for (line <- lines) {
      val trimmed = line.trim
      if (trimmed == "widgets:") {
        inWidgets = true
      } else if (inWidgets && trimmed.matches("^[a-zA-Z].*") && !line.startsWith(" ")) {
        inWidgets = false
      } else if (inWidgets && line.startsWith("  ") && !line.startsWith("    ") && trimmed.endsWith(":")) {
        current = trimmed.stripSuffix(":")
      } else if (inWidgets && current != null && trimmed.startsWith("default:")) {
        val raw = trimmed.stripPrefix("default:").trim
        defaults(current) = raw.stripPrefix("\"").stripSuffix("\"").stripPrefix("'").stripSuffix("'")
      }
    }
    defaults.toMap
  }

  private def parseFlatMap(block: String): Map[String, String] = {
    block.split("\n").flatMap { line =>
      kvPat.findFirstMatchIn(line).map(m => m.group(1).trim -> m.group(2).trim)
    }.toMap
  }
}

trait PathProvider {
  def get(key: String): String
}

final class YamlPathProvider(map: Map[String, String], platform: String) extends PathProvider {
  def get(key: String): String = map.getOrElse(key,
    throw new NoSuchElementException(s"Path key '$key' not found for platform $platform"))
}

trait SecretsProvider {
  def get(key: String): String
}

final class EnvSecretsProvider(bindings: Map[String, String]) extends SecretsProvider {
  def get(key: String): String = {
    val envKey = key.toUpperCase.replace(".", "_").replace("-", "_")
    sys.env.getOrElse(envKey,
      throw new NoSuchElementException(s"Secret not found: $key (env: $envKey)"))
  }
}

trait WidgetProvider {
  def get(name: String): String
}

final class EnvWidgetProvider(defaults: Map[String, String]) extends WidgetProvider {
  def get(name: String): String = {
    val envKey = name.toUpperCase
    sys.env.getOrElse(envKey, defaults.getOrElse(name,
      throw new NoSuchElementException(s"Widget not found: $name")))
  }
}

object DisplayAdapter {
  def show(df: org.apache.spark.sql.DataFrame, label: String = ""): Unit = {
    if (label.nonEmpty) println(s"[display:$label]")
    df.show(truncate = false)
  }
}

trait FsProvider {
  def ls(path: String): Seq[String]
  def mkdirs(path: String): Unit
  def rm(path: String, recurse: Boolean = false): Unit
  def cp(src: String, dst: String): Unit
}

final class LocalFsProvider(workDir: String, platform: String) extends FsProvider {
  private def dbfsToLocal(path: String): String = {
    val normalized = path.replace("\\", "/").replace("dbfs:/", "").replace("/dbfs/", "").stripPrefix("/")
    if (platform == "aws-emr") {
      s"s3://$normalized"
    } else if (platform == "gcp-dataproc") {
      s"gs://$normalized"
    } else {
      val local = Paths.get(workDir, normalized.split("/"): _*)
      Option(local.getParent).foreach(p => Files.createDirectories(p))
      local.toString
    }
  }

  def ls(path: String): Seq[String] = {
    val p = Paths.get(dbfsToLocal(path))
    if (Files.isDirectory(p)) {
      Files.list(p).toArray.map(_.toString).toSeq
    } else {
      Seq.empty
    }
  }

  def mkdirs(path: String): Unit = {
    Files.createDirectories(Paths.get(dbfsToLocal(path)))
  }

  def rm(path: String, recurse: Boolean): Unit = {
    val p = Paths.get(dbfsToLocal(path))
    if (Files.isDirectory(p) && recurse) {
      Files.walk(p).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete(_))
    } else if (Files.exists(p)) {
      Files.delete(p)
    }
  }

  def cp(src: String, dst: String): Unit = {
    Files.copy(Paths.get(dbfsToLocal(src)), Paths.get(dbfsToLocal(dst)))
  }
}
