/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Core.Storage.Kv;
using Microsoft.AspNetCore.Mvc;

namespace CamusDB.App.Controllers;

/// <summary>
/// Reports the engine settings this node resolved, so a benchmark can record what a measurement
/// actually ran under rather than what a configuration file happened to mention.
///
/// <para>It reports every field of the resolved <see cref="Kahuna.EmbeddedKahunaOptions"/> under its
/// engine name and in the engine's units, including fields that have no <c>kahuna.*</c> key.
/// <c>SHOW VARIABLES</c> reports the same values for the fields that have a key, under the key's name
/// and in the key's units.</para>
///
/// <para>Needs no credential when authentication is off. With authentication on, the authentication
/// middleware requires a valid bearer token here, as on every route outside its exempt list — only
/// <c>/ping</c>, <c>/health</c> and <c>/v1/cluster/health</c> answer without one. The response is
/// operational configuration, not data, and the one credential-shaped option is redacted. Keep it on a
/// trusted interface.</para>
/// </summary>
[ApiController]
public sealed class EngineSettingsController : ControllerBase
{
    private readonly EmbeddedKahuna kahuna;

    public EngineSettingsController(EmbeddedKahuna kahuna) => this.kahuna = kahuna;

    [HttpGet]
    [Route("/v1/engine-settings")]
    public JsonResult GetEngineSettings() => new(new EngineSettingsResponse(EngineSettingsReader.Describe(kahuna.Options)));
}
