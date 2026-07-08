// FinSight AI - Frontend configuration
// Update these two values with your deployed API Gateway stage + API key,
// then re-zip and re-deploy to AWS Amplify.
window.FINSIGHT_CONFIG = {
  // e.g. https://abc123.execute-api.us-east-1.amazonaws.com/prod
  API_BASE_URL: "REPLACE_WITH_API_GATEWAY_INVOKE_URL",
  // the value of the x-api-key generated in API Gateway (Section 14)
  API_KEY: "REPLACE_WITH_API_KEY",
};
