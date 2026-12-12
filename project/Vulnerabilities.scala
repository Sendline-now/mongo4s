import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}

object Vulnerabilities {

  final case class Coordinates(module: String, version: String) {
    override def toString: String = s"$module:$version"
  }

  private val Endpoint = URI.create("https://api.osv.dev/v1/query")

  private val Advisory = """"id"\s*:\s*"((?:GHSA|CVE|OSV|MAL)-[^"]+)"""".r

  def of(artifacts: Seq[Coordinates]): Seq[(Coordinates, Seq[String])] = {
    val client = HttpClient.newHttpClient()

    artifacts.distinct.sortBy(_.toString).flatMap { artifact =>
      val query    = s"""{"version": "${artifact.version}", "package": {"name": "${artifact.module}", "ecosystem": "Maven"}}"""
      val request  = HttpRequest.newBuilder(Endpoint).POST(HttpRequest.BodyPublishers.ofString(query)).build()
      val response = client.send(request, HttpResponse.BodyHandlers.ofString())

      if (response.statusCode != 200) sys.error(s"osv.dev answered ${response.statusCode} for $artifact")

      val found = Advisory.findAllMatchIn(response.body).map(_.group(1)).toSeq.distinct
      if (found.isEmpty) None else Some(artifact -> found)
    }
  }

}
