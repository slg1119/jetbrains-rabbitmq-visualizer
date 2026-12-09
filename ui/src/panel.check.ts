import { defineCheck } from 'orca/testing'
import { loading, healthy, warning, down, jobsDetail, connections, sqsSnapshot } from './fixtures'
import { topology, adminUsers, adminDenied } from './fixtures-topology'
import { tapScenarios } from './fixtures-tap'
export default defineCheck({
  loading: {requests:{'rmq.snapshot':()=>loading}},
  healthy: {requests:{'rmq.snapshot':()=>healthy}},
  sqs: {requests:{'rmq.snapshot':()=>sqsSnapshot}},
  warning: {requests:{'rmq.snapshot':()=>warning}},
  'queue-detail': {persisted:{plugin:{activeTab:'queues',selectedQueue:{vhost:'/',name:'jobs'}}},requests:{'rmq.snapshot':()=>healthy,'rmq.queue':()=>jobsDetail}},
  'queue-detail-readonly': {settings:{readOnly:true},persisted:{plugin:{activeTab:'queues',selectedQueue:{vhost:'/',name:'jobs'}}},requests:{'rmq.snapshot':()=>healthy,'rmq.queue':()=>jobsDetail}},
  connections: {persisted:{plugin:{activeTab:'connections'}},requests:{'rmq.snapshot':()=>healthy,'rmq.list':()=>connections}},
  down: {requests:{'rmq.snapshot':()=>down}},
  topology: {persisted:{plugin:{activeTab:'topology'}},requests:{'rmq.snapshot':()=>healthy,'rmq.topology':()=>topology}},
  'topology-dlx': {persisted:{plugin:{activeTab:'topology',topologyView:'dlx'}},requests:{'rmq.snapshot':()=>healthy,'rmq.topology':()=>topology}},
  admin: {persisted:{plugin:{activeTab:'admin',adminSection:'users'}},requests:{'rmq.snapshot':()=>healthy,'rmq.admin':()=>adminUsers}},
  ...tapScenarios,
  'admin-denied': {persisted:{plugin:{activeTab:'admin',adminSection:'policies'}},requests:{'rmq.snapshot':()=>healthy,'rmq.admin':()=>adminDenied}}
})
