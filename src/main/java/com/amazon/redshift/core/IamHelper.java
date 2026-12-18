package com.amazon.redshift.core;

import com.amazon.redshift.CredentialsHolder;
import com.amazon.redshift.IPlugin;
import com.amazon.redshift.plugin.utils.CacheKeyEncoder;
import com.amazon.redshift.plugin.utils.CredentialCache;
import com.amazon.redshift.RedshiftProperty;
import com.amazon.redshift.jdbc.RedshiftConnectionImpl;
import com.amazon.redshift.logger.LogLevel;
import com.amazon.redshift.logger.RedshiftLogger;
import com.amazon.redshift.plugin.utils.RequestUtils;
import com.amazon.redshift.util.ClassUtils;
import com.amazon.redshift.util.GT;
import com.amazon.redshift.util.RedshiftException;
import com.amazon.redshift.util.RedshiftProperties;
import com.amazon.redshift.util.RedshiftState;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.http.apache.ProxyConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.redshift.RedshiftClient;
import software.amazon.awssdk.services.redshift.RedshiftClientBuilder;
import software.amazon.awssdk.services.redshift.model.Association;
import software.amazon.awssdk.services.redshift.model.Cluster;
import software.amazon.awssdk.services.redshift.model.DescribeClustersRequest;
import software.amazon.awssdk.services.redshift.model.DescribeClustersResponse;
import software.amazon.awssdk.services.redshift.model.DescribeCustomDomainAssociationsRequest;
import software.amazon.awssdk.services.redshift.model.DescribeCustomDomainAssociationsResponse;
import software.amazon.awssdk.services.redshift.model.Endpoint;
import software.amazon.awssdk.services.redshift.model.GetClusterCredentialsRequest;
import software.amazon.awssdk.services.redshift.model.GetClusterCredentialsResponse;
import software.amazon.awssdk.services.redshift.model.GetClusterCredentialsWithIamRequest;
import software.amazon.awssdk.services.redshift.model.GetClusterCredentialsWithIamResponse;
import software.amazon.awssdk.services.redshiftserverless.RedshiftServerlessClientBuilder;

import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class IamHelper extends IdpAuthHelper {
  static final int MAX_AMAZONCLIENT_RETRY = 5;
  static final int MAX_AMAZONCLIENT_RETRY_DELAY_MS = 1000;

  private static final String KEY_PREFERRED_ROLE = "preferred_role";
  private static final String KEY_ROLE_SESSION_NAME = "roleSessionName";
  private static final String KEY_ROLE_ARN = "roleArn";

  // Type of GetClusterCredential API
  public static final int GET_CLUSTER_CREDENTIALS_V1_API = 1;
  public static final int GET_CLUSTER_CREDENTIALS_IAM_V2_API = 2;
  public static final int GET_CLUSTER_CREDENTIALS_SAML_V2_API = 3;
  public static final int GET_CLUSTER_CREDENTIALS_JWT_V2_API = 4;
  public static final int GET_SERVERLESS_CREDENTIALS_V1_API = 5;

  private static final Pattern HOST_PATTERN =
          Pattern.compile("(.+)\\.(.+)\\.(.+).redshift(-dev)?\\.amazonaws\\.com(.)*");

  private static final Pattern SERVERLESS_WORKGROUP_HOST_PATTERN =
          Pattern.compile("(.+)\\.(.+)\\.(.+).redshift-serverless(-dev)?\\.amazonaws\\.com(.)*");

  enum CredentialProviderType
  {
    NONE, PROFILE, IAM_KEYS_WITH_SESSION, IAM_KEYS, PLUGIN
  }

  private static final Map<String, GetClusterCredentialsResponse> credentialsCache = CredentialCache.create();
  private static final Map<String, GetClusterCredentialsWithIamResponse> credentialsV2Cache = CredentialCache.create();

  private IamHelper() {
  }

  /**
   * Helper function to handle IAM connection properties. If any IAM related
   * connection property is specified, all other <b>required</b> IAM properties
   * must be specified too or else it throws an error.
   *
   * @param info
   *          Redshift client settings used to authenticate if connection should
   *          be granted.
   * @param settings
   *          Redshift IAM settings
   * @param log
   *          Redshift logger
   * 
   * @return New property object with properties from auth profile and given
   *         input info properties, if auth profile found. Otherwise same
   *         property object as info return.
   *
   * @throws RedshiftException
   *           If an error occurs.
   */
  public static RedshiftProperties setIAMProperties(RedshiftProperties info, RedshiftJDBCSettings settings, RedshiftLogger log)
      throws RedshiftException {
    try {
      
      // Common code for IAM and Native Auth
      info = setAuthProperties(info, settings, log);

      // IAM keys 
      String iamAccessKey = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.IAM_ACCESS_KEY_ID.getName(),
          info);

      String iamSecretKey = RedshiftConnectionImpl
          .getOptionalConnSetting(RedshiftProperty.IAM_SECRET_ACCESS_KEY.getName(), info);

      String iamSessionToken = RedshiftConnectionImpl
          .getOptionalConnSetting(RedshiftProperty.IAM_SESSION_TOKEN.getName(), info);
      
      String authProfile = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.AUTH_PROFILE.getName(), info);

      String host = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.HOST.getName(), info);
      String userSetServerless = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.IS_SERVERLESS.getName(), info);
      Boolean hasUserSetServerless = false;
      if(null != userSetServerless) {
        hasUserSetServerless = "true".equalsIgnoreCase(userSetServerless);
      }
      String acctId = null;
      String workGroup = null;

      Matcher mProvisioned = null;
      Matcher mServerless = null;

      if(null != host)
      {
        mProvisioned = HOST_PATTERN.matcher(host);
        mServerless = SERVERLESS_WORKGROUP_HOST_PATTERN.matcher(host);
      }
      String clusterId = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.CLUSTER_IDENTIFIER.getName(), info);

      if ((null != mProvisioned && mProvisioned.matches()) || (null != clusterId && clusterId.startsWith("redshift-serverless-")))
      {
        // provisioned vanilla OR serverless backdoor which allows calling getClusterCredentials which is a provisioned API
        if (RedshiftLogger.isEnable())
          log.logInfo("Code flow for regular provisioned cluster");

        clusterId = RedshiftConnectionImpl.getRequiredConnSetting(RedshiftProperty.CLUSTER_IDENTIFIER.getName(), info);
      }
      else if (null != mServerless && mServerless.matches())
      {
        // serverless vanilla
        // do nothing, regular serverless logic flow
        if (RedshiftLogger.isEnable())
          log.logInfo("Code flow for regular serverless cluster");

//        String isServerless = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.IS_SERVERLESS.getName(), info);
//        settings.m_isServerless = isServerless == null ? false : Boolean.valueOf(isServerless);

        settings.m_isServerless = true;
        acctId = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.SERVERLESS_ACCT_ID.getName(), info);
        workGroup = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.SERVERLESS_WORK_GROUP.getName(), info);
      }
      else if (hasUserSetServerless)
      {
        // hostname doesn't match serverless regex but serverless set to true explicitly by user
        // when ready for implementation, remove setting of the isServerless property automatically in parseUrl(),
        // set it here instead
        // currently do nothing as server does not support cname for serverless

        settings.m_isServerless = true;
        workGroup = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.SERVERLESS_WORK_GROUP.getName(), info);
        acctId = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.SERVERLESS_ACCT_ID.getName(), info);

        if(workGroup != null)
        {
          // workgroup specified by user - serverless nlb call
          // check for serverlessAcctId to enter serverless NLB logic flow, for when we implement this for serverless after server side is ready
          // currently do nothing as regular code flow is sufficient
          if (RedshiftLogger.isEnable())
            log.logInfo("Code flow for nlb serverless cluster");
        }
        else
        {
          // attempt serverless cname call - currently not supported by server
          // currently sets isCname to true which will be asserted on later, as cname for serverless is not supported yet
          if (RedshiftLogger.isEnable())
            log.logInfo("Code flow for cname serverless cluster");
          settings.m_isCname = true;
        }
      }
      else
      {
        if (RedshiftLogger.isEnable())
          log.logInfo("Code flow for nlb/cname in provisioned clusters");

        // attempt provisioned cname call
        // cluster id will be fetched upon describing custom domain name
        settings.m_isCname = true;
      }

      String awsRegion = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.AWS_REGION.getName(), info);
      String endpointUrl = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.ENDPOINT_URL.getName(), info);
      String stsEndpointUrl = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.STS_ENDPOINT_URL.getName(),
          info);

      String profile = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.AWS_PROFILE.getName(), info);
      if (profile == null)
        profile = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.AWS_PROFILE.getName().toLowerCase(),
            info);
      String iamDuration = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.IAM_DURATION.getName(), info);

      String iamAutoCreate = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.USER_AUTOCREATE.getName(),
          info);
      String iamDbUser = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.DB_USER.getName(), info);
      String iamDbGroups = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.DB_GROUPS.getName(), info);
      String iamForceLowercase = RedshiftConnectionImpl
          .getOptionalConnSetting(RedshiftProperty.FORCE_LOWERCASE.getName(), info);
      String iamGroupFederation = RedshiftConnectionImpl
          .getOptionalConnSetting(RedshiftProperty.GROUP_FEDERATION.getName(), info);
      String dbName = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.DBNAME.getName(), info);

      String hosts = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.HOST.getName(), info);
      String ports = RedshiftConnectionImpl.getOptionalConnSetting(RedshiftProperty.PORT.getName(), info);

      settings.m_clusterIdentifier = clusterId;

      if (!settings.m_isServerless && !settings.m_isCname
              && (null == settings.m_clusterIdentifier || settings.m_clusterIdentifier.isEmpty()))
      {
        RedshiftException err = new RedshiftException(
            GT.tr("Missing connection property {0}", RedshiftProperty.CLUSTER_IDENTIFIER.getName()),
            RedshiftState.UNEXPECTED_ERROR);

        if (RedshiftLogger.isEnable())
          log.log(LogLevel.ERROR, err.toString());

        throw err;
      }

      if (settings.m_isServerless) {
        settings.m_acctId = acctId;
        settings.m_workGroup = workGroup;
      }

      // Regions.fromName(string) requires the string to be lower case and in
      // this format:
      // E.g. "us-west-2"
      if (null != awsRegion) {
        settings.m_awsRegion = awsRegion.trim().toLowerCase();
      }

      if (null != endpointUrl) {
        settings.m_endpoint = endpointUrl;
      } else {
        settings.m_endpoint = System.getProperty("redshift.endpoint-url");
      }

      if (null != stsEndpointUrl) {
        settings.m_stsEndpoint = stsEndpointUrl;
      } else {
        settings.m_stsEndpoint = System.getProperty("sts.endpoint-url");
      }

      if (null != profile) {
        settings.m_profile = profile;
      }

      if (null != iamDuration) {
        try {
          settings.m_iamDuration = Integer.parseInt(iamDuration);
          if (settings.m_iamDuration < 900 || settings.m_iamDuration > 3600) {
            RedshiftException err = new RedshiftException(
                GT.tr("Invalid connection property value or type range(900-3600) {0}",
                    RedshiftProperty.IAM_DURATION.getName()),
                RedshiftState.UNEXPECTED_ERROR);

            if (RedshiftLogger.isEnable())
              log.log(LogLevel.ERROR, err.toString());

            throw err;
          }
        } catch (NumberFormatException e) {
          RedshiftException err = new RedshiftException(GT.tr("Invalid connection property value {0} : {1}",
              RedshiftProperty.IAM_DURATION.getName(), iamDuration), RedshiftState.UNEXPECTED_ERROR, e);

          if (RedshiftLogger.isEnable())
            log.log(LogLevel.DEBUG, err.toString());

          throw err;
        }
      }

      if (null != iamAccessKey) {
        settings.m_iamAccessKeyID = iamAccessKey;
      }

      // Because the secret access key should be hidden, and most applications
      // (for example:
      // SQL Workbench) only hide passwords, Amazon has requested that we allow
      // the
      // secret access key to be passed as either the IAMSecretAccessKey
      // property or
      // as a password value.
      if (null != iamSecretKey) {
        if (Utils.isNullOrEmpty(settings.m_iamAccessKeyID)) {
          RedshiftException err = new RedshiftException(
              GT.tr("Missing connection property {0}", RedshiftProperty.IAM_ACCESS_KEY_ID.getName()),
              RedshiftState.UNEXPECTED_ERROR);

          if (RedshiftLogger.isEnable())
            log.log(LogLevel.ERROR, err.toString());

          throw err;
        }

        settings.m_iamSecretKey = iamSecretKey;
        if (settings.m_iamSecretKey.isEmpty()) {
          settings.m_iamSecretKey = settings.m_password;
        }
      } else {
        settings.m_iamSecretKey = settings.m_password;
      }

      if (null != iamSessionToken) {
        if (Utils.isNullOrEmpty(settings.m_iamAccessKeyID)) {
          RedshiftException err = new RedshiftException(
              GT.tr("Missing connection property {0}", RedshiftProperty.IAM_ACCESS_KEY_ID.getName()),
              RedshiftState.UNEXPECTED_ERROR);

          if (RedshiftLogger.isEnable())
            log.log(LogLevel.ERROR, err.toString());
          throw err;
        }
        settings.m_iamSessionToken = iamSessionToken;
      }

      settings.m_autocreate = iamAutoCreate == null ? null : Boolean.valueOf(iamAutoCreate);

      settings.m_forceLowercase = iamForceLowercase == null ? null : Boolean.valueOf(iamForceLowercase);

      settings.m_groupFederation = iamGroupFederation == null ? false : Boolean.valueOf(iamGroupFederation);

      if (null != iamDbUser) {
        settings.m_dbUser = iamDbUser;
      }

      settings.m_dbGroups = (iamDbGroups != null)
          ? Arrays.asList((settings.m_forceLowercase != null && settings.m_forceLowercase
              ? iamDbGroups.toLowerCase(Locale.getDefault()) : iamDbGroups).split(","))
          : Collections.<String>emptyList();

      settings.m_Schema = dbName;
      if (hosts != null) {
        settings.m_host = hosts;
      }
      if (ports != null) {
        settings.m_port = Integer.parseInt(ports);
      }

      setIAMCredentials(settings, log, authProfile);

      return info;
    } catch (RedshiftException re) {
      if (RedshiftLogger.isEnable())
        log.logError(re);

      throw re;
    }
  }

  /**
   * Helper function to create the appropriate credential providers.
   *
   * @throws RedshiftException
   *           If an unspecified error occurs.
   */
  private static void setIAMCredentials(RedshiftJDBCSettings settings, RedshiftLogger log, String authProfile) throws RedshiftException {
    AwsCredentialsProvider provider;
    CredentialProviderType providerType = CredentialProviderType.NONE;
    boolean idpCredentialsRefresh = false;
    String idpToken = null;

    if (!Utils.isNullOrEmpty(settings.m_credentialsProvider)) {
      if (!Utils.isNullOrEmpty(settings.m_profile)) {
        RedshiftException err = new RedshiftException(
            GT.tr("Conflict in connection property setting {0} and {1}",
                RedshiftProperty.CREDENTIALS_PROVIDER.getName(), RedshiftProperty.AWS_PROFILE.getName()),
            RedshiftState.UNEXPECTED_ERROR);

        if (RedshiftLogger.isEnable())
          log.log(LogLevel.ERROR, err.toString());

        throw err;
      }

      if (Utils.isNullOrEmpty(authProfile)
            && !Utils.isNullOrEmpty(settings.m_iamAccessKeyID)) {
        RedshiftException err = new RedshiftException(
            GT.tr("Conflict in connection property setting {0} and {1}",
                RedshiftProperty.CREDENTIALS_PROVIDER.getName(), RedshiftProperty.IAM_ACCESS_KEY_ID.getName()),
            RedshiftState.UNEXPECTED_ERROR);

        if (RedshiftLogger.isEnable())
          log.log(LogLevel.ERROR, err.toString());

        throw err;
      }

      try {
        Class<? extends AwsCredentialsProvider> clazz = ClassUtils.forName(
                settings.m_credentialsProvider, AwsCredentialsProvider.class,
                IamHelper.class.getClassLoader());

        provider = clazz.newInstance();
        if (provider instanceof IPlugin) {
          IPlugin plugin = ((IPlugin) provider);

          providerType = CredentialProviderType.PLUGIN;
          plugin.setLogger(log);
          plugin.setGroupFederation(settings.m_groupFederation);
          for (Map.Entry<String, String> entry : settings.m_pluginArgs.entrySet()) {
            String pluginArgKey = entry.getKey();
            plugin.addParameter(pluginArgKey, entry.getValue());

            if (KEY_PREFERRED_ROLE.equalsIgnoreCase(pluginArgKey))
              settings.m_preferredRole = entry.getValue();
            else if (KEY_ROLE_ARN.equalsIgnoreCase(pluginArgKey))
              settings.m_roleArn = entry.getValue();
            else if (KEY_ROLE_SESSION_NAME.equalsIgnoreCase(pluginArgKey))
              settings.m_roleSessionName = entry.getValue();
            else if (RedshiftProperty.DB_GROUPS_FILTER.getName().equalsIgnoreCase(pluginArgKey))
              settings.m_dbGroupsFilter = entry.getValue();
          }
        }
      } catch (InstantiationException | IllegalAccessException | ClassNotFoundException
          | ClassCastException e) {
        RedshiftException err = new RedshiftException(
            GT.tr("Invalid credentials provider class {0}", settings.m_credentialsProvider),
            RedshiftState.UNEXPECTED_ERROR, e);

        if (RedshiftLogger.isEnable())
          log.log(LogLevel.ERROR, err.toString());

        throw err;
      } catch (NumberFormatException e) {
        RedshiftException err = new RedshiftException(
            GT.tr("{0} : {1}", e.getMessage(), settings.m_credentialsProvider), RedshiftState.UNEXPECTED_ERROR, e);

        if (RedshiftLogger.isEnable())
          log.log(LogLevel.ERROR, err.toString());

        throw err;
      }
    } else if (!Utils.isNullOrEmpty(settings.m_profile)) {
      if (Utils.isNullOrEmpty(authProfile)
            && !Utils.isNullOrEmpty(settings.m_iamAccessKeyID)) {
        RedshiftException err = new RedshiftException(GT.tr("Conflict in connection property setting {0} and {1}",
            RedshiftProperty.AWS_PROFILE.getName(), RedshiftProperty.IAM_ACCESS_KEY_ID.getName()),
            RedshiftState.UNEXPECTED_ERROR);

        if (RedshiftLogger.isEnable())
          log.log(LogLevel.ERROR, err.toString());

        throw err;
      }

      provider = new PluginProfilesCredentialsProvider(settings, log);
      providerType = CredentialProviderType.PROFILE;
    } else if (!Utils.isNullOrEmpty(settings.m_iamAccessKeyID)) {
      AwsCredentials credentials;

      if (!Utils.isNullOrEmpty(settings.m_iamSessionToken)) {
        credentials = AwsSessionCredentials.create(settings.m_iamAccessKeyID, settings.m_iamSecretKey, settings.m_iamSessionToken);
        providerType = CredentialProviderType.IAM_KEYS_WITH_SESSION;
      } else {
        credentials = AwsBasicCredentials.create(settings.m_iamAccessKeyID, settings.m_iamSecretKey);
        providerType = CredentialProviderType.IAM_KEYS;
      }

      provider = StaticCredentialsProvider.create(credentials);
    } else {
      provider = DefaultCredentialsProvider.builder()
              .build();
    }

    if (RedshiftLogger.isEnable())
      log.log(LogLevel.DEBUG, "IDP Credential Provider {0}:{1}", provider, settings.m_credentialsProvider);

    int getClusterCredentialApiType = findTypeOfGetClusterCredentialsAPI(settings);

    if (getClusterCredentialApiType == GET_CLUSTER_CREDENTIALS_V1_API
        || getClusterCredentialApiType == GET_CLUSTER_CREDENTIALS_IAM_V2_API
        || getClusterCredentialApiType == GET_SERVERLESS_CREDENTIALS_V1_API)
    {
      if (RedshiftLogger.isEnable())
        log.log(LogLevel.DEBUG, "Calling provider.getCredentials()");

      // Provider will cache the credentials, it's OK to call getCredentials()
      // here.
      AwsCredentials credentials = provider.resolveCredentials();
      if (credentials instanceof CredentialsHolder) {
        idpCredentialsRefresh = ((CredentialsHolder) credentials).isRefresh();

        // autoCreate, user and password from URL take priority.
        CredentialsHolder.IamMetadata im = ((CredentialsHolder) credentials).getMetadata();
        if (null != im) {
          Boolean autoCreate = im.getAutoCreate();
          String dbUser = im.getDbUser();
          String samlDbUser = im.getSamlDbUser();
          String profileDbUser = im.getProfileDbUser();
          String dbGroups = im.getDbGroups();
          boolean forceLowercase = im.getForceLowercase();
          boolean allowDbUserOverride = im.getAllowDbUserOverride();
          if (null == settings.m_autocreate) {
            settings.m_autocreate = autoCreate;
          }

          if (null == settings.m_forceLowercase) {
            settings.m_forceLowercase = forceLowercase;
          }

          /*
           * Order of precedence when configuring settings.m_dbUser:
           *
           * If allowDbUserOverride = true: 1. Value from SAML assertion. 2.
           * Value from connection string setting. 3. Value from credentials
           * profile setting.
           *
           * If allowDbUserOverride = false (default): 1. Value from connection
           * string setting. 2. Value from credentials profile setting. 3. Value
           * from SAML assertion.
           */
          if (allowDbUserOverride) {
            if (null != samlDbUser) {
              settings.m_dbUser = samlDbUser;
            } else if (null != dbUser) {
              settings.m_dbUser = dbUser;
            } else if (null != profileDbUser) {
              settings.m_dbUser = profileDbUser;
            }
          } else {
            if (null != dbUser) {
              settings.m_dbUser = dbUser;
            } else if (null != profileDbUser) {
              settings.m_dbUser = profileDbUser;
            } else if (null != samlDbUser) {
              settings.m_dbUser = samlDbUser;
            }
          }

          if (settings.m_dbGroups.isEmpty() && null != dbGroups) {
            settings.m_dbGroups = Arrays
                .asList((settings.m_forceLowercase ? dbGroups.toLowerCase(Locale.getDefault()) : dbGroups).split(","));
          }
        }
      }

      if ("*".equals(settings.m_username) && null == settings.m_dbUser) {
        RedshiftException err = new RedshiftException(
            GT.tr("Missing connection property {0}", RedshiftProperty.DB_USER.getName()),
            RedshiftState.UNEXPECTED_ERROR);

        if (RedshiftLogger.isEnable())
          log.log(LogLevel.ERROR, err.toString());

        throw err;
      }
    } // V1 Or IAM_V2 for provisional cluster or serverless
    else {
      // TODO not yet decided
      if (RedshiftLogger.isEnable())
        log.log(LogLevel.DEBUG, "groupFederation=" + settings.m_groupFederation);

      // Check for GetClusterCredentialsV2 cache
      // Combine key of IDP and V2 API
      String key = null;
      GetClusterCredentialsWithIamResponse credentials = null;

      if (!settings.m_iamDisableCache) {
        key = getCredentialsV2CacheKey(settings, providerType, provider, getClusterCredentialApiType, false);
        credentials = credentialsV2Cache.get(key);
      }

      if (credentials == null
              || RequestUtils.isCredentialExpired(credentials.expiration())) {
        // If not found or expired
        // Get IDP token
        if (providerType == CredentialProviderType.PLUGIN) {
          IPlugin plugin = (IPlugin) provider;

          if (RedshiftLogger.isEnable())
            log.log(LogLevel.DEBUG, "Calling plugin.getIdpToken()");

          idpToken = plugin.getIdpToken();
        }

        settings.m_idpToken = idpToken;
      }
    } // Group federation API for plugin

    setClusterCredentials(provider, settings, log, providerType, idpCredentialsRefresh, getClusterCredentialApiType);
  }

  /**
   * Calls the AWS SDK methods to return temporary credentials. The expiration
   * date is returned as the local time set by the client machines OS.
   *
   * @throws RedshiftException
   *           If getting the cluster credentials fails.
   */
  private static void setClusterCredentials(AwsCredentialsProvider credProvider, RedshiftJDBCSettings settings,
      RedshiftLogger log, CredentialProviderType providerType, boolean idpCredentialsRefresh,
      int getClusterCredentialApiType) throws RedshiftException {
    try {

      RedshiftClientBuilder builder = RedshiftClient.builder();
      builder = (RedshiftClientBuilder) setBuilderConfiguration(settings, log, builder);

      switch (getClusterCredentialApiType) {
        case GET_CLUSTER_CREDENTIALS_V1_API:
          // Call Provision cluster V1 API
          RedshiftClient client = builder.credentialsProvider(credProvider).build();

          callDescribeCustomDomainNameAssociationsAPIForV1(settings, client, log);
          callDescribeClustersAPIForV1(settings, client, log);

          if (RedshiftLogger.isEnable())
            log.log(LogLevel.DEBUG, "Call V1 API of GetClusterCredentials");

          GetClusterCredentialsResponse result = getClusterCredentialsResult(settings, client, log, providerType,
                  credProvider, idpCredentialsRefresh);

          settings.m_username = result.dbUser();
          settings.m_password = result.dbPassword();

          if (RedshiftLogger.isEnable())
          {
            Date now = new Date();
            log.logInfo(now + ": Using GetClusterCredentialsResult with expiration " + result.expiration());
          }

          break;

        case GET_SERVERLESS_CREDENTIALS_V1_API:
          // Serverless V1 API
          ServerlessIamHelper serverlessIamHelper = new ServerlessIamHelper(settings, log, credProvider);

          if (null == settings.m_host || settings.m_port == 0) {
            serverlessIamHelper.describeConfiguration(settings);
          }

          if (RedshiftLogger.isEnable())
            log.log(LogLevel.DEBUG, "Call Serverless V1 API of GetCredentials");

          serverlessIamHelper.getCredentialsResult(settings, providerType, credProvider, idpCredentialsRefresh);

          break;

        case GET_CLUSTER_CREDENTIALS_IAM_V2_API:
          // Call V2 IAM API Provision

          RedshiftClient iamClient = builder.credentialsProvider(credProvider).build();

          callDescribeCustomDomainNameAssociationsAPIForV2(settings, iamClient, log);
          callDescribeClustersAPIForV2(settings, iamClient, log);

          if (RedshiftLogger.isEnable())
            log.log(LogLevel.DEBUG, "Call V2 API of GetClusterCredentials");

          GetClusterCredentialsWithIamResponse iamResult = getClusterCredentialsResultV2(settings, iamClient, log, providerType,
                  credProvider, getClusterCredentialApiType);

          settings.m_username = iamResult.dbUser();
          settings.m_password = iamResult.dbPassword();

          // result will contain TimeToRefresh
          if (RedshiftLogger.isEnable()) {
            Date now = new Date();
            log.logInfo(now + ": Using GetClusterCredentialsResultV2 with expiration " + iamResult.expiration());
            log.logInfo(now + ": Using GetClusterCredentialsResultV2 with TimeToRefresh " + iamResult.nextRefreshTime());
          }

          break;
      }
    }
    catch (SdkClientException e)
    {
      RedshiftException err = new RedshiftException(GT.tr("IAM error retrieving temp credentials: {0}", e.getMessage()),
          RedshiftState.UNEXPECTED_ERROR, e);

      if (RedshiftLogger.isEnable())
        log.log(LogLevel.ERROR, err.toString());

      throw err;
    }
  }

  /**
   * Helper function to call the DescribeClustersAPIForV2 for IAM clients for provisioned clusters
   */
  static void callDescribeClustersAPIForV2(RedshiftJDBCSettings settings, RedshiftClient iamClient, RedshiftLogger log)
  {
    if (null == settings.m_host || settings.m_port == 0)
    {
      if (RedshiftLogger.isEnable())
        log.logInfo("calling describe clusters API with clusterID : " + settings.m_clusterIdentifier);

      DescribeClustersRequest req = DescribeClustersRequest.builder()
              .clusterIdentifier(settings.m_clusterIdentifier)
              .build();
      DescribeClustersResponse resp = iamClient.describeClusters(req);
      List<Cluster> clusters = resp.clusters();
      if (clusters.isEmpty()) {
        throw SdkClientException.create("Failed to describeClusters.");
      }

      Cluster cluster = clusters.get(0);
      Endpoint endpoint = cluster.endpoint();
      if (null == endpoint) {
        throw SdkClientException.create("Cluster is not fully created yet.");
      }

      settings.m_host = endpoint.address();
      settings.m_port = endpoint.port();
    }
  }

  /**
   * Helper function to call the DescribeClustersAPIForV1 for provisioned clusters
   */
  static void callDescribeClustersAPIForV1(RedshiftJDBCSettings settings, RedshiftClient client, RedshiftLogger log)
  {
    if (null == settings.m_host || settings.m_port == 0)
    {
      if (RedshiftLogger.isEnable())
        log.logInfo("calling describe clusters API with clusterID : " + settings.m_clusterIdentifier);

      DescribeClustersRequest req = DescribeClustersRequest.builder()
              .clusterIdentifier(settings.m_clusterIdentifier)
              .build();
      DescribeClustersResponse resp = client.describeClusters(req);
      List<Cluster> clusters = resp.clusters();
      if (clusters.isEmpty()) {
        throw SdkClientException.create("Failed to describeClusters.");
      }

      Cluster cluster = clusters.get(0);
      Endpoint endpoint = cluster.endpoint();
      if (null == endpoint) {
        throw SdkClientException.create("Cluster is not fully created yet.");
      }

      settings.m_host = endpoint.address();
      settings.m_port = endpoint.port();
    }
  }

  /**
   * Helper function to call the DescribeCustomDomainNameAssociationsAPI for IAM clients for provisioned clusters
   */
  static void callDescribeCustomDomainNameAssociationsAPIForV2(RedshiftJDBCSettings settings, RedshiftClient iamClient, RedshiftLogger log) throws RedshiftException
  {
    if(settings.m_isCname)
    {
      DescribeCustomDomainAssociationsRequest.Builder describeRequestBuilder = DescribeCustomDomainAssociationsRequest.builder();

      if(null != settings.m_host)
      {
        // this is traditional case where we pass in the host, aka custom domain name to the API
        if (RedshiftLogger.isEnable())
          log.logInfo("calling describe cname associations API with hostname : " + settings.m_host);

        describeRequestBuilder.customDomainName(settings.m_host);
      }
      else
      {
        if (RedshiftLogger.isEnable())
          log.logInfo("No CNAME provided. No-op.");
        return;
      }

      try
      {
        DescribeCustomDomainAssociationsRequest describeRequest = describeRequestBuilder.build();
        DescribeCustomDomainAssociationsResponse describeResponse = iamClient.describeCustomDomainAssociations(describeRequest);
        List<Association> associations = describeResponse.associations();
        // API itself will throw if result list's count is 0, so we enter catch case
        if(associations.stream().count() > 1)
        {
          if (RedshiftLogger.isEnable())
            log.logInfo("Multiple associations received for provided custom domain name : " + describeRequest.customDomainName() + ". Only one expected.");
          return;
        }

        String clusterID = describeResponse.associations().get(0).certificateAssociations().get(0).clusterIdentifier();
        if(null != clusterID && !clusterID.isEmpty()) {
          settings.m_clusterIdentifier = clusterID;
          if (RedshiftLogger.isEnable())
            log.logDebug("setting cluster ID to : " + settings.m_clusterIdentifier);
        }
      }
      catch (Exception ex)
      {
        if (RedshiftLogger.isEnable())
          log.logInfo("No cluster identifier received from Redshift CNAME lookup. Setting CNAME to false.");
        settings.m_isCname = false;      }
    }
  }

  /**
   * Helper function to call the DescribeCustomDomainNameAssociationsAPI for provisioned clusters
   */
  static void callDescribeCustomDomainNameAssociationsAPIForV1(RedshiftJDBCSettings settings, RedshiftClient client, RedshiftLogger log) throws RedshiftException
  {
    if(settings.m_isCname)
    {
      DescribeCustomDomainAssociationsRequest.Builder describeRequestBuilder = DescribeCustomDomainAssociationsRequest.builder();

      if(null != settings.m_host)
      {
        // this is traditional case where we pass in the host, aka custom domain name to the API
        if (RedshiftLogger.isEnable())
          log.logInfo("calling describe cname associations API with hostname : " + settings.m_host);

        describeRequestBuilder.customDomainName(settings.m_host);
      }
      else
      {
        if (RedshiftLogger.isEnable())
          log.logInfo("No CNAME provided. No-op.");
        return;
      }

      try
      {
        DescribeCustomDomainAssociationsRequest describeRequest = describeRequestBuilder.build();
        DescribeCustomDomainAssociationsResponse describeResponse = client.describeCustomDomainAssociations(describeRequest);
        List<Association> associations = describeResponse.associations();
        // API itself will throw if result list's count is 0, so we enter catch case
        if(associations.stream().count() > 1)
        {
          if (RedshiftLogger.isEnable())
            log.logInfo("Multiple associations received for provided custom domain name : " + describeRequest.customDomainName() + ". Only one expected.");
          return;
        }

        String clusterID = describeResponse.associations().get(0).certificateAssociations().get(0).clusterIdentifier();
        if(null != clusterID && !clusterID.isEmpty()) {
          settings.m_clusterIdentifier = clusterID;
          if (RedshiftLogger.isEnable())
            log.logDebug("setting cluster ID to : " + settings.m_clusterIdentifier);
        }
      }
      catch (Exception ex)
      {
        if (RedshiftLogger.isEnable())
          log.logInfo("No cluster identifier received from Redshift CNAME lookup. Setting CNAME to false.");
        settings.m_isCname = false;
      }
    }
  }

  private static synchronized GetClusterCredentialsResponse getClusterCredentialsResult(
          RedshiftJDBCSettings settings,
          RedshiftClient client,
          RedshiftLogger log,
          CredentialProviderType providerType,
          AwsCredentialsProvider provider,
          boolean idpCredentialsRefresh) throws SdkClientException {

    String key = null;
    GetClusterCredentialsResponse credentials = null;

    if (!settings.m_iamDisableCache) {
      key = getCredentialsCacheKey(settings, providerType, provider, false);
      credentials = credentialsCache.get(key);
    }

    if (credentials == null || (providerType == CredentialProviderType.PLUGIN && idpCredentialsRefresh)
            || RequestUtils.isCredentialExpired(credentials.expiration())) {
      if (RedshiftLogger.isEnable())
        log.logInfo("GetClusterCredentials NOT from cache");

      if (!settings.m_iamDisableCache)
        credentialsCache.remove(key);

      if(settings.m_isCname)
      {
        // construct request packet with cname
        GetClusterCredentialsRequest request = constructRequestForGetClusterCredentials(settings, true, log);

        try
        {
          // make api call with cname
          credentials = makeGetClusterCredentialsAPICall(request, credentials, client, log);
        }
        catch(SdkClientException sdkClientException)
        {
          // if api call with cname fails, recreate request packet with clusterid and re-make api call

          if(RedshiftLogger.isEnable())
          {
            log.logInfo("GetClusterCredentials API call failed with CNAME request. Retrying with ClusterID.");
          }

            request = constructRequestForGetClusterCredentials(settings, false, log);
            credentials = makeGetClusterCredentialsAPICall(request, credentials, client, log);
        }
      }
      else
      {
        // construct request packet with clusterid and make api call
        GetClusterCredentialsRequest request = constructRequestForGetClusterCredentials(settings, false, log);
        credentials = makeGetClusterCredentialsAPICall(request, credentials, client, log);
      }

      if (!settings.m_iamDisableCache)
        credentialsCache.put(key, credentials);
    }
    else
    {
      if (RedshiftLogger.isEnable())
        log.logInfo("GetClusterCredentials from cache");
    }

    return credentials;
  }

  /**
   * Helper function to construct the request object for GetClusterCredentials API
   */
  static GetClusterCredentialsRequest constructRequestForGetClusterCredentials(RedshiftJDBCSettings settings, boolean constructWithCname, RedshiftLogger log)
  {
    GetClusterCredentialsRequest.Builder requestBuilder = GetClusterCredentialsRequest.builder();

    if (settings.m_iamDuration > 0)
    {
      requestBuilder.durationSeconds(settings.m_iamDuration);
    }

    requestBuilder.dbName(settings.m_Schema);
    requestBuilder.dbUser(settings.m_dbUser == null ? settings.m_username : settings.m_dbUser);
    requestBuilder.autoCreate(settings.m_autocreate);
    requestBuilder.dbGroups(settings.m_dbGroups);

    if(constructWithCname)
    {
      requestBuilder.customDomainName(settings.m_host);
    }
    else
    {
      requestBuilder.clusterIdentifier(settings.m_clusterIdentifier);
    }

    if (RedshiftLogger.isEnable())
    {
      log.logInfo(requestBuilder.toString());
    }

    return requestBuilder.build();
  }

  /**
   * Helper function to make the API call to GetClusterCredentials
   */
  static GetClusterCredentialsResponse makeGetClusterCredentialsAPICall(GetClusterCredentialsRequest request, GetClusterCredentialsResponse credentials, RedshiftClient client, RedshiftLogger log)
  {
    for (int i = 0; i < MAX_AMAZONCLIENT_RETRY; ++i)
    {
      try
      {
        credentials = client.getClusterCredentials(request);
        break;
      }
      catch (SdkClientException sdkClientException)
      {
        if(RedshiftLogger.isEnable())
          log.logDebug("Call to getClusterCredentials failed with error: " + sdkClientException.getMessage());
        checkForApiCallRateExceedError(sdkClientException, i, "getClusterCredentialsResult", log);
      }
    }

    return credentials;
  }

  static void checkForApiCallRateExceedError(SdkClientException sdkClientException, int i, String callerMethod, RedshiftLogger log)
      throws SdkClientException {
    if (sdkClientException.getMessage().contains("Rate exceeded") && i < MAX_AMAZONCLIENT_RETRY - 1) {
      if (RedshiftLogger.isEnable())
        log.logInfo(callerMethod + " caught 'Rate exceeded' error...");
      try {
        Thread.sleep(MAX_AMAZONCLIENT_RETRY_DELAY_MS);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
      }
    } else {
      throw sdkClientException;
    }
  }

  private static synchronized GetClusterCredentialsWithIamResponse getClusterCredentialsResultV2(
          RedshiftJDBCSettings settings,
          RedshiftClient client,
          RedshiftLogger log,
          CredentialProviderType providerType,
          AwsCredentialsProvider provider,
          int getClusterCredentialApiType) throws SdkClientException {
    String key = null;
    GetClusterCredentialsWithIamResponse credentials = null;

    if (!settings.m_iamDisableCache)
    {
      key = getCredentialsV2CacheKey(settings, providerType, provider, getClusterCredentialApiType, false);
      credentials = credentialsV2Cache.get(key);
    }

    if (credentials == null || (providerType == CredentialProviderType.PLUGIN && settings.m_idpToken != null)
            || RequestUtils.isCredentialExpired(credentials.expiration()))
    {
      if (RedshiftLogger.isEnable())
        log.logInfo("GetClusterCredentialsV2 NOT from cache");

      if (!settings.m_iamDisableCache)
        credentialsV2Cache.remove(key);

      if(settings.m_isCname)
      {
        // construct request packet with cname
        GetClusterCredentialsWithIamRequest request = constructRequestForGetClusterCredentialsWithIAM(settings, true, log);

        try
        {
          // make api call with cname
          credentials = makeGetClusterCredentialsWithIAMAPICall(request, credentials, client, log);
        }
        catch (SdkClientException sdkClientException)
        {
          // if api call with cname fails, recreate request packet with clusterid and re-make api call

          if(RedshiftLogger.isEnable())
          {
            log.logInfo("GetClusterCredentials API call failed with CNAME request. Retrying with ClusterID.");
          }

          request = constructRequestForGetClusterCredentialsWithIAM(settings, false, log);
          credentials = makeGetClusterCredentialsWithIAMAPICall(request, credentials, client, log);
        }
      }
      else
      {
        // construct request packet with clusterid and make api call
        GetClusterCredentialsWithIamRequest request = constructRequestForGetClusterCredentialsWithIAM(settings, false, log);
        credentials = makeGetClusterCredentialsWithIAMAPICall(request, credentials, client, log);
      }

      if (!settings.m_iamDisableCache)
        credentialsV2Cache.put(key, credentials);
    }
    else
    {
      if (RedshiftLogger.isEnable())
        log.logInfo("GetClusterCredentialsV2 from cache");
    }

    return credentials;
  }

  /**
   * Helper function to construct the request object for GetClusterCredentialsWithIAM API
   */
  static GetClusterCredentialsWithIamRequest constructRequestForGetClusterCredentialsWithIAM(RedshiftJDBCSettings settings, boolean constructWithCname, RedshiftLogger log)
  {
    GetClusterCredentialsWithIamRequest.Builder requestBuilder = GetClusterCredentialsWithIamRequest.builder();

    if (settings.m_iamDuration > 0) {
      requestBuilder.durationSeconds(settings.m_iamDuration);
    }
    requestBuilder.dbName(settings.m_Schema);

    if (constructWithCname)
    {
      requestBuilder.customDomainName(settings.m_host);
    }
    else
    {
      requestBuilder.clusterIdentifier(settings.m_clusterIdentifier);
    }

    if (RedshiftLogger.isEnable())
      log.logInfo(requestBuilder.toString());

    return requestBuilder.build();
  }

  /**
   * Helper function to make the API call to GetClusterCredentialsWithIAM
   */
  static GetClusterCredentialsWithIamResponse makeGetClusterCredentialsWithIAMAPICall(
          GetClusterCredentialsWithIamRequest request,
          GetClusterCredentialsWithIamResponse credentials,
          RedshiftClient client,
          RedshiftLogger log)
  {
    for (int i = 0; i < MAX_AMAZONCLIENT_RETRY; ++i)
    {
      try
      {
        credentials = client.getClusterCredentialsWithIAM(request);
        break;
      }
      catch (SdkClientException sdkClientException)
      {
        checkForApiCallRateExceedError(sdkClientException, i, "getClusterCredentialsResultV2", log);
      }
    }

    return credentials;
  }

  /**
   * Returns the plugin behind this connection, if any.
   *
   * @param providerType how the credentials are being obtained.
   * @param provider     the credentials provider.
   * @return the plugin, or null when no plugin is in use.
   */
  private static IPlugin pluginBehind(CredentialProviderType providerType,
      AwsCredentialsProvider provider) {
    if (providerType == CredentialProviderType.PLUGIN && provider instanceof IPlugin) {
      return (IPlugin) provider;
    }

    return null;
  }

  static String getCredentialsCacheKey(RedshiftJDBCSettings settings, CredentialProviderType providerType,
      AwsCredentialsProvider provider, boolean serverless) {
    String dbGroups = "";

    if (settings.m_dbGroups != null && !settings.m_dbGroups.isEmpty()) {
      Collections.sort(settings.m_dbGroups);
      dbGroups = String.join(",", settings.m_dbGroups);
    }

    // The plugin's key describes the credentials this request is made with. It belongs here
    // because the same database user on the same cluster can be requested with different
    // plugin credentials, and the results are not interchangeable.
    String pluginKey = "";
    IPlugin keyedPlugin = pluginBehind(providerType, provider);

    if (keyedPlugin != null) {
      pluginKey = keyedPlugin.getCacheKey();
    }

    // A credentials provider named by the connection but not implementing IPlugin leaves the
    // provider type NONE, so the key above says nothing about it. The class decides which
    // credentials are resolved, so two connections naming different classes must not collide.
    String providerClass =
        (settings.m_credentialsProvider == null) ? "" : settings.m_credentialsProvider;

    // Encoded rather than joined on a delimiter. Several of these are values the caller
    // chooses - a schema or database user may itself contain the separator - so a joined key
    // lets one field absorb its neighbour and two different requests produce one key. Some are
    // credentials, and the key is held for as long as the driver is loaded.
    //
    // m_host and m_isCname take part because the request is scoped by them on the custom domain
    // path: constructRequestForGetClusterCredentials and the serverless request builder both
    // send customDomainName(m_host).
    List<Object> components = new ArrayList<Object>();

    components.add(pluginKey);
    components.add(providerClass);
    components.add((!serverless) ? settings.m_clusterIdentifier : settings.m_acctId);
    components.add((serverless && settings.m_workGroup != null) ? settings.m_workGroup : null);
    components.add(settings.m_dbUser == null ? settings.m_username : settings.m_dbUser);
    components.add(settings.m_Schema);
    components.add(dbGroups);
    components.add(settings.m_autocreate);
    components.add(settings.m_iamDuration);
    components.add(settings.m_host);
    components.add(settings.m_isCname);
    // Select the regional endpoint, and with it the partition, that issues and authorizes the
    // request. A result obtained through one is not valid for a connection pointed at another.
    // These do not scope the key to an account: that follows from the signing credentials.
    components.add(settings.m_awsRegion);
    components.add(settings.m_endpoint);

    switch (providerType) {
    case PROFILE: {
      components.add(settings.m_profile);
      break;
    }

    case IAM_KEYS_WITH_SESSION: {
      components.add(settings.m_iamAccessKeyID);
      components.add(settings.m_iamSecretKey);
      components.add(settings.m_iamSessionToken);
      break;
    }

    case IAM_KEYS: {
      components.add(settings.m_iamAccessKeyID);
      components.add(settings.m_iamSecretKey);
      break;
    }

    default: {
      break;
    }

    } // Switch

    return CacheKeyEncoder.encode(components);
  }


  static String getCredentialsV2CacheKey(RedshiftJDBCSettings settings, CredentialProviderType providerType,
                                         AwsCredentialsProvider provider, int getClusterCredentialApiType, boolean serverless) {
    // The plugin's key describes the credentials this request is made with, as it does in
    // getCredentialsCacheKey. The same database on the same cluster can be requested with
    // different plugin credentials, and the results are not interchangeable.
    //
    // No delimiter is needed around it even though getCacheKey() is a public SPI free to return
    // a value of any length: the encoder length-prefixes each component, so the length rather
    // than the content fixes the boundary.
    String pluginKey = "";
    IPlugin keyedPlugin = pluginBehind(providerType, provider);

    if (keyedPlugin != null) {
      pluginKey = keyedPlugin.getCacheKey();
    }

    // Encoded rather than joined on a delimiter, for the reasons given in
    // getCredentialsCacheKey: several of these are values the caller chooses and may themselves
    // contain the separator, and m_idpToken, m_iamSecretKey and m_iamSessionToken are
    // credentials that would otherwise sit verbatim in a key held for as long as the driver is
    // loaded.
    List<Object> components = new ArrayList<Object>();

    components.add(pluginKey);
    components.add((settings.m_credentialsProvider == null) ? "" : settings.m_credentialsProvider);
    components.add((!serverless) ? settings.m_clusterIdentifier : settings.m_acctId);
    components.add((serverless && settings.m_workGroup != null) ? settings.m_workGroup : null);
    components.add(settings.m_Schema);
    components.add(settings.m_iamDuration);
    components.add(settings.m_host);
    components.add(settings.m_isCname);
    // Select the regional endpoint, and with it the partition, that issues and authorizes the
    // request. A result obtained through one is not valid for a connection pointed at another.
    // These do not scope the key to an account: that follows from the signing credentials.
    components.add(settings.m_awsRegion);
    components.add(settings.m_endpoint);

    // The API type decides which request is sent and therefore which of the parameters below
    // take part in it, so it belongs in the key in its own right. The parameters themselves are
    // added unconditionally, with null where the chosen API does not use them, to keep the
    // component sequence the same shape on every path.
    components.add(getClusterCredentialApiType);

    boolean samlV2 = getClusterCredentialApiType == GET_CLUSTER_CREDENTIALS_SAML_V2_API;
    boolean jwtV2 = getClusterCredentialApiType == GET_CLUSTER_CREDENTIALS_JWT_V2_API;

    components.add(samlV2 ? settings.m_preferredRole : null);
    components.add(samlV2 ? settings.m_dbGroupsFilter : null);
    components.add(jwtV2 ? settings.m_idpToken : null);
    components.add(jwtV2 ? settings.m_roleArn : null);
    components.add(jwtV2 ? settings.m_roleSessionName : null);

    switch (providerType) {
    case PROFILE: {
      components.add(settings.m_profile);
      break;
    }

    case IAM_KEYS_WITH_SESSION: {
      components.add(settings.m_iamAccessKeyID);
      components.add(settings.m_iamSecretKey);
      components.add(settings.m_iamSessionToken);
      break;
    }

    case IAM_KEYS: {
      components.add(settings.m_iamAccessKeyID);
      components.add(settings.m_iamSecretKey);
      break;
    }

    default: {
      break;
    }

    } // Switch

    return CacheKeyEncoder.encode(components);
  }


  private static int findTypeOfGetClusterCredentialsAPI(RedshiftJDBCSettings settings) {

    if (!settings.m_isServerless)
    {
      if (!settings.m_groupFederation)
        return GET_CLUSTER_CREDENTIALS_V1_API;
      else
      {
          return GET_CLUSTER_CREDENTIALS_IAM_V2_API;
      }
    } else {
      // Serverless
        return GET_SERVERLESS_CREDENTIALS_V1_API;
    }
  }

  static AwsClientBuilder setBuilderConfiguration(RedshiftJDBCSettings settings, RedshiftLogger log,
                                                      AwsClientBuilder<?, ?> builder) {
    ProxyConfiguration proxyConfig = RequestUtils.getProxyConfiguration(log);

    if (proxyConfig != null) {
      ApacheHttpClient.Builder httpClientBuilder = ApacheHttpClient.builder();
      httpClientBuilder.proxyConfiguration(proxyConfig);
      if (builder instanceof RedshiftClientBuilder) {
        ((RedshiftClientBuilder) builder).httpClient(httpClientBuilder.build());
      } else if (builder instanceof RedshiftServerlessClientBuilder) {
        ((RedshiftServerlessClientBuilder) builder).httpClient(httpClientBuilder.build());
      }
    }

    if (RedshiftLogger.isEnable()) {
      log.logInfo("setBuilderConfiguration: settings.m_endpoint= " + settings.m_endpoint + " settings.m_awsRegion = "
          + settings.m_awsRegion);
    }


    if (settings.m_endpoint != null) {
        builder.endpointOverride(URI.create(settings.m_endpoint));
    }
    if (settings.m_awsRegion != null && !settings.m_awsRegion.isEmpty()) {
      builder.region(Region.of(settings.m_awsRegion));
    }

    return builder;
  }
}
