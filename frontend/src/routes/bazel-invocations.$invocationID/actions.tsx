import { createFileRoute } from "@tanstack/react-router";
import { ActionsTab } from "@/components/ActionsTab";
import { apolloClient } from "@/components/ApolloWrapper";
import { InvocationDataNotFoundAlert } from "@/components/pages/InvocationDataNotFoundAlert";
import { getFragmentData, gql } from "@/graphql/__generated__";
import { NotFoundError } from "@/main";
import { generatePageTitle } from "@/utils/generatePageTitle";

const GET_BAZEL_INVOCATION_ACTIONS = gql(/* GraphQL */ `
  query GetBazelInvocationActions($invocationID: UUID!) {
    getBazelInvocation(invocationID: $invocationID) {
      id
      actions(
        where: { success: false }
        orderBy: { field: START_TIME, direction: ASC }
        first: 500
      ) {
        edges {
          node {
            ...BazelInvocationActions
          }
        }
      }
    }
  }
`);

const BAZEL_INVOCATION_ACTIONS_FRAGMENT = gql(/* GraphQL */ `
  fragment BazelInvocationActions on Action {
    id
    label
    type
    success
    exitCode
    commandLine
    startTime
    endTime
    failureCode
    failureMessage
    configuration {
      id
      configurationID
      mnemonic
      platformName
      cpu
      makeVariables
    }
    stdout {
      ...FileDetails
    }
    stderr {
      ...FileDetails
    }
  }
`);

export const Route = createFileRoute(
  "/bazel-invocations/$invocationID/actions",
)({
  component: RouteComponent,
  loader: async ({ params }) => {
    const { data, error } = await apolloClient.query({
      errorPolicy: "all",
      query: GET_BAZEL_INVOCATION_ACTIONS,
      variables: { invocationID: params.invocationID },
      fetchPolicy: "network-only",
    });

    if (!data?.getBazelInvocation) {
      throw new NotFoundError("invocation", error?.message);
    }

    // This tab shows the actions that failed. An invocation saved with
    // every action keeps the successful ones as well.
    const actions = (data.getBazelInvocation.actions.edges ?? []).flatMap(
      (edge) =>
        edge?.node
          ? [getFragmentData(BAZEL_INVOCATION_ACTIONS_FRAGMENT, edge.node)]
          : [],
    );

    return { actions };
  },
  head: (_ctx) => ({
    meta: [
      {
        title: generatePageTitle([
          "Invocation",
          "Failed actions",
          _ctx.params.invocationID,
        ]),
      },
    ],
  }),
});

function RouteComponent() {
  const { actions } = Route.useLoaderData();

  if (actions.length === 0) {
    return <InvocationDataNotFoundAlert type="actions" />;
  }

  // TODO (isakstenstrom): Maybe we should fetch the logs here instead?
  return <ActionsTab actions={actions} />;
}
