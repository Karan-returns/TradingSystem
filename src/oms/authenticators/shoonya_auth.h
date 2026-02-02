#pragma once

#include <string>
#include <nlohmann/json.hpp>
#include "../../interfaces/oms/IAuthenticator.h"

namespace orchestrator::oms::auth {

/**
 * Authenticator implementation for Shoonya OMS authentication service.
 * Implements IAuthenticator interface for HTTP-based OMS authentication.
 */
class AuthShoonya : public ::interfaces::oms::IAuthenticator {
public:
    /**
     * Constructor
     * 
     * @param uid User ID
     * @param password Plain text password (will be hashed with SHA256)
     * @param factor2 Second factor (e.g., TOTP)
     * @param vc Vendor code
     * @param apiKey Plain text API key (will be hashed as SHA256(uid|apiKey))
     * @param imei IMEI/Device identifier
     * @param apkversion APK version (default: "1.0.0")
     * @param source Source identifier (default: "API")
     */
    AuthShoonya(const std::string& uid,
                const std::string& password,
                const std::string& factor2,
                const std::string& vc,
                const std::string& apiKey,
                const std::string& imei,
                const std::string& apkversion = "1.0.0",
                const std::string& source = "API");

    /**
     * Perform authentication with the configured upstream service.
     * 
     * @return JSON response from the authentication API (empty JSON on failure)
     */
    nlohmann::json authenticate() override;

private:
    /**
     * Compute SHA256 hash of a string and return as hex string
     * @param input Input string to hash
     * @return Hex string representation of SHA256 hash
     */
    static std::string sha256(const std::string& input);

    std::string uid_;
    std::string pwdHash_;      // SHA256(password)
    std::string factor2_;
    std::string vc_;
    std::string appkeyHash_;   // SHA256(uid|apiKey)
    std::string imei_;
    std::string apkversion_;
    std::string source_;
};

/**
 * Legacy free function for backward compatibility.
 * Creates an AuthShoonya instance and calls authenticate().
 * 
 * @param uid User ID
 * @param password Plain text password (will be hashed with SHA256)
 * @param factor2 Second factor (e.g., TOTP)
 * @param vc Vendor code
 * @param apiKey Plain text API key (will be hashed as SHA256(uid|apiKey))
 * @param imei IMEI/Device identifier
 * @param apkversion APK version (default: "1.0.0")
 * @param source Source identifier (default: "API")
 * @return JSON response from the authentication API (empty JSON on failure)
 */
nlohmann::json authenticateShoonyaUser(const std::string& uid,
                                       const std::string& password,
                                       const std::string& factor2,
                                       const std::string& vc,
                                       const std::string& apiKey,
                                       const std::string& imei,
                                       const std::string& apkversion = "1.0.0",
                                       const std::string& source = "API");

} // namespace orchestrator::oms::auth


// ============================================================
// Authentication Response:
// ============================================================

// {
//   "access_type": [
//     "WEB",
//     "TT",
//     "MOB",
//     "API"
//   ],
//   "actid": "FN182960",
//   "brkname": "FINV",
//   "brnchid": "HO",
//   "dmsg": "",
//   "email": "karanbansal0809@gmail.com",
//   "exarr": [
//     "NSE",
//     "NIPO",
//     "BSE",
//     "BSTAR"
//   ],
//   "exch_prd": [
//     {
//       "exch": "NSE",
//       "prds": [
//         "C",
//         "I",
//         "H",
//         "B"
//       ]
//     },
//     {
//       "exch": "NIPO",
//       "prds": [
//         "C"
//       ]
//     },
//     {
//       "exch": "BSE",
//       "prds": [
//         "C",
//         "I",
//         "H",
//         "B"
//       ]
//     },
//     {
//       "exch": "BSTAR",
//       "prds": [
//         "C"
//       ]
//     }
//   ],
//   "lastaccesstime": "1770049855",
//   "lastpwdtime": "1770049764",
//   "m_num": "6280070751",
//   "mws": {},
//   "orarr": [
//     "MKT",
//     "LMT",
//     "SL-LMT",
//     "SL-MKT"
//   ],
//   "prarr": [
//     {
//       "exch": [
//         "NSE",
//         "BSE",
//         "NIPO",
//         "BSTAR"
//       ],
//       "prd": "C",
//       "s_prdt_ali": "CNC"
//     },
//     {
//       "exch": [],
//       "prd": "M",
//       "s_prdt_ali": "NRML"
//     },
//     {
//       "exch": [
//         "NSE",
//         "BSE"
//       ],
//       "prd": "I",
//       "s_prdt_ali": "MIS"
//     },
//     {
//       "exch": [
//         "NSE",
//         "BSE"
//       ],
//       "prd": "H",
//       "s_prdt_ali": "CO"
//     },
//     {
//       "exch": [
//         "NSE",
//         "BSE"
//       ],
//       "prd": "B",
//       "s_prdt_ali": "BO"
//     }
//   ],
//   "request_time": "22:00:55 02-02-2026",
//   "stat": "Ok",
//   "susertoken": "ecb81375be544fc67f549f090f033023067c8160d34a7a9a87ccb2de5638f1f9",
//   "susertokenspl": "9bf219204989127f94e2e582d52716f56c74f8ef792d0b50ef3184adb374b514",
//   "uid": "FN182960",
//   "uname": "KARAN BANSAL",
//   "values": []
// }

// ✅ Authentication successful!

// Session Token: ecb81375be544fc67f54...
// User ID: FN182960
// Account ID: FN182960
