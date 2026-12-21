import { AccountError } from "./api";
export type DataDeployment = {
  prepareIngest?: boolean;
  endpoint: string;
  allowedOrigins: string[];
  liveOnly?: boolean;
};
export function validateDeployment(deployment: DataDeployment) {
  if (
    !deployment ||
    !Array.isArray(deployment.allowedOrigins) ||
    !deployment.allowedOrigins.length ||
    deployment.allowedOrigins.length > 64 ||
    !deployment.allowedOrigins.includes(deployment.endpoint)
  )
    throw new AccountError("invalid-origin");
  for (const origin of deployment.allowedOrigins) {
    const url = new URL(origin);
    if (
      url.protocol !== "https:" ||
      url.origin !== origin ||
      url.username ||
      url.password
    )
      throw new AccountError("invalid-origin");
  }
}
