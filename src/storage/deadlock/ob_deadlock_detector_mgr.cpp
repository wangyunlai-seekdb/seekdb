/*
 * Copyright (c) 2025 OceanBase.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "ob_deadlock_detector_mgr.h"
#include <algorithm>
#include "lib/thread/ob_thread_name.h"
#include "share/rc/ob_server_runtime.h"
#include "storage/deadlock/ob_lcl_scheme/ob_lcl_node.h"
#include "ob_deadlock_inner_table_service.h"

namespace oceanbase
{
namespace share
{
namespace detector
{

using namespace common;
uint64_t ObDeadLockDetectorMgr::InnerAllocHandle::InnerFactory::create_count_ = 0;
uint64_t ObDeadLockDetectorMgr::InnerAllocHandle::InnerFactory::release_count_ = 0;
const char * MEMORY_LABEL = "DeadLock";
constexpr int64_t DEADLOCK_LOCAL_TASK_QUEUE_LIMIT = 64 * 1024;

ObDeadLockDetectorMgr::Task::Task(const TaskType type)
  : type_(type),
    phase_width_us_(0),
    lclv_(INVALID_VALUE),
    send_ts_(INVALID_VALUE)
{
}

int ObDeadLockDetectorMgr::Task::set_lcl_state(const UserBinaryKey &dest_key,
                                              const int64_t lclv,
                                              const ObLCLLabel &label,
                                              const int64_t send_ts,
                                              const int32_t phase_width_us)
{
  int ret = OB_SUCCESS;
  if (!dest_key.is_valid() || INVALID_VALUE == lclv ||
      !label.is_valid() || INVALID_VALUE == send_ts || phase_width_us <= 0) {
    ret = OB_INVALID_ARGUMENT;
  } else {
    dest_key_ = dest_key;
    lclv_ = lclv;
    label_ = label;
    send_ts_ = send_ts;
    phase_width_us_ = phase_width_us;
  }
  return ret;
}

int ObDeadLockDetectorMgr::Task::set_cycle_info(const ObDeadLockCycleInfo &cycle_info)
{
  int ret = OB_SUCCESS;
  if (!cycle_info.is_valid()) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_FAIL(cycle_info_.assign(cycle_info))) {
  }
  return ret;
}

int ObDeadLockDetectorMgr::Task::set_parent_notification(const UserBinaryKey &parent_key,
                                                        const UserBinaryKey &child_key)
{
  int ret = OB_SUCCESS;
  if (!parent_key.is_valid() || !child_key.is_valid()) {
    ret = OB_INVALID_ARGUMENT;
  } else {
    dest_key_ = parent_key;
    child_key_ = child_key;
  }
  return ret;
}

int ObDeadLockDetectorMgr::push_task_(Task *task)
{
  int ret = OB_SUCCESS;
  if (tasks_.get_size() >= DEADLOCK_LOCAL_TASK_QUEUE_LIMIT) {
    ret = OB_EAGAIN;
  } else if (!tasks_.add_last(task)) {
    ret = OB_ERR_UNEXPECTED;
  }
  if (ret != OB_SUCCESS) {
    OB_DELETE(Task, MEMORY_LABEL, task);
  }
  return ret;
}

int ObDeadLockDetectorMgr::post_lcl_state_(const UserBinaryKey &dest_key,
                                          const int64_t lclv,
                                          const ObLCLLabel &label,
                                          const int64_t send_ts,
                                          const int32_t phase_width_us)
{
  int ret = OB_SUCCESS;
  Task *task = OB_NEW(Task, MEMORY_LABEL, TaskType::LCL_STATE);
  if (OB_ISNULL(task)) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_FAIL(task->set_lcl_state(dest_key, lclv, label, send_ts, phase_width_us))) {
    OB_DELETE(Task, MEMORY_LABEL, task);
  } else {
    ret = push_task_(task);
  }
  return ret;
}

int ObDeadLockDetectorMgr::post_cycle_info_(const ObDeadLockCycleInfo &cycle_info)
{
  int ret = OB_SUCCESS;
  Task *task = OB_NEW(Task, MEMORY_LABEL, TaskType::CYCLE_INFO);
  if (OB_ISNULL(task)) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_FAIL(task->set_cycle_info(cycle_info))) {
    OB_DELETE(Task, MEMORY_LABEL, task);
  } else {
    ret = push_task_(task);
  }
  return ret;
}

int ObDeadLockDetectorMgr::post_parent_notification_(const UserBinaryKey &parent_key,
                                                    const UserBinaryKey &child_key)
{
  int ret = OB_SUCCESS;
  Task *task = OB_NEW(Task, MEMORY_LABEL, TaskType::PARENT_NOTIFICATION);
  if (OB_ISNULL(task)) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_FAIL(task->set_parent_notification(parent_key, child_key))) {
    OB_DELETE(Task, MEMORY_LABEL, task);
  } else {
    ret = push_task_(task);
  }
  return ret;
}

void ObDeadLockDetectorMgr::dispatch_tasks_()
{
  // Yield to periodic propagation even if handling a message queues more messages.
  constexpr int64_t batch_size = 64;
  for (int64_t i = 0; i < batch_size && !tasks_.is_empty() && !is_stopping_(); ++i) {
    Task *task = tasks_.remove_first();
    switch (task->type_) {
    case TaskType::LCL_STATE:
      (void)process_lcl_state_(task->dest_key_, task->lclv_, task->label_, task->send_ts_, task->phase_width_us_);
      break;
    case TaskType::CYCLE_INFO:
      (void)process_cycle_info_(task->cycle_info_);
      break;
    case TaskType::PARENT_NOTIFICATION:
      (void)process_parent_notification_(task->dest_key_, task->child_key_);
      break;
    }
    OB_DELETE(Task, MEMORY_LABEL, task);
  }
}

ObDeadLockDetectorMgr::ObDeadLockDetectorMgr()
  : is_inited_(false), stopping_(false), next_scan_ts_(INT64_MAX)
{}

/* * * * * * definition of ObDeadLockDetectorMgr::InnerAllocHandle * * * * */


void ObDeadLockDetectorMgr::InnerAllocHandle::free_value(ObIDeadLockDetector *p)
{
  inner_factory_.release(p);
}

LinkHashNode<UserBinaryKey>* ObDeadLockDetectorMgr::
  InnerAllocHandle::alloc_node(ObIDeadLockDetector *p)
{
  UNUSED(p);
  return OB_NEW(LinkHashNode<UserBinaryKey>, MEMORY_LABEL);
}

void ObDeadLockDetectorMgr::InnerAllocHandle::free_node(LinkHashNode<UserBinaryKey> *node)
{
  if (node != nullptr) {
    //ob_free(node);
    OB_DELETE(LinkHashNode<UserBinaryKey>, MEMORY_LABEL, node);
  }
}

/* * * * * * define for ObDeadLockDetectorMgr::InnerFactory * * * * */

// Create a new detector instance
int ObDeadLockDetectorMgr::InnerAllocHandle::InnerFactory::create(const UserBinaryKey &key,
                                                                  const DetectCallBack &on_detect_operation,
                                                                  const CollectCallBack &on_collect_operation,
                                                                  const ObDetectorPriority &priority,
                                                                  const uint64_t start_delay,
                                                                  const uint32_t count_down_allow_detect,
                                                                  const bool auto_activate_when_detected,
                                                                  DetectorKind kind,
                                                                  ObIDeadLockDetector *&p_detector)
{
  int ret = OB_SUCCESS;

  ObMemAttr attr(MEMORY_LABEL);
  int64_t alived_count = ATOMIC_LOAD(&create_count_) - ATOMIC_LOAD(&release_count_);
  if (alived_count > 50 * 1000) {// limit in 5w active nodes
    ret = OB_ERR_UNEXPECTED;
    DETECT_LOG(WARN, "too many detector", K(alived_count), KR(ret));
  } else if (nullptr ==
     (p_detector =
     (ObIDeadLockDetector *)ob_malloc(sizeof(ObLCLNode), attr))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
    DETECT_LOG(WARN, "DetectorFactory alloc new detector failed", KR(ret));
  } else {
    p_detector = new (p_detector) ObLCLNode(key,
                                            ATOMIC_AAF(&logic_id_, 1),
                                            on_detect_operation,
                                            on_collect_operation,
                                            priority,
                                            start_delay,
                                            count_down_allow_detect,
                                            auto_activate_when_detected,
                                            kind);
    if (false == static_cast<ObLCLNode*>(p_detector)->
                 is_successfully_constructed()) {
      ret = OB_INIT_FAIL;
      DETECT_LOG(WARN, "construct ObLCLNode obj failed", KR(ret));
      server_free(p_detector);
    } else {
      ATOMIC_INC(&create_count_);
    }
  }

  return ret;
}

// destroy a created detector instance, free its memory
void ObDeadLockDetectorMgr::InnerAllocHandle::InnerFactory::release(ObIDeadLockDetector *p_detector)
{
  if (nullptr == p_detector) {
    DETECT_LOG_RET(WARN, common::OB_INVALID_ARGUMENT, "p_detector is nullptr", KP(p_detector));
  } else {
    p_detector->~ObIDeadLockDetector();
    ob_free(p_detector);
    ATOMIC_INC(&release_count_);
  }
}

/* * * * * * definition of ObDeadLockDetectorMgr::DetectorRefGuard * * * * */

// guard should only used on stack, auto-revert pointer when guard destructed
ObDeadLockDetectorMgr::DetectorRefGuard::~DetectorRefGuard()
{
  ObDeadLockDetectorMgr *p_deadlock_detector_mgr = ::oceanbase::share::server_service<::oceanbase::share::detector::ObDeadLockDetectorMgr>();
  if (OB_ISNULL(p_deadlock_detector_mgr)) {
    DETECT_LOG_RET(ERROR, OB_ERR_UNEXPECTED, "can not get ObDeadLockDetectorMgr", KP(p_deadlock_detector_mgr));
  } else {
    p_deadlock_detector_mgr->detector_map_.revert(p_detector_);
  }
}

int ObDeadLockDetectorMgr::DetectorRefGuard::set_detector(ObIDeadLockDetector* p_detector)
{
  CHECK_ARGS(p_detector);
  p_detector_ = p_detector;
  return OB_SUCCESS;
}

/* * * * * * define for ObDeadLockDetectorMgr * * * * */

int ObDeadLockDetectorMgr::server_module_init(ObDeadLockDetectorMgr *&p_deadlock_detector_mgr)
{
  int ret = OB_SUCCESS;
  if (OB_FAIL(p_deadlock_detector_mgr->init())) {
  }
  return ret;
}

int ObDeadLockDetectorMgr::init()
{
  int ret = OB_SUCCESS;
  if (is_inited_) {
    ret = OB_INIT_TWICE;
  } else if (OB_FAIL(ObDeadLockInnerTableService::init())) {
  } else if (OB_FAIL(scan_cond_.init(ObWaitEventIds::DEFAULT_COND_WAIT))) {
  } else if (OB_FAIL(detector_map_.init(ObMemAttr(MEMORY_LABEL)))) {
    scan_cond_.destroy();
  } else {
    set_run_wrapper(share::server_runtime());
    ATOMIC_STORE(&stopping_, false);
    next_scan_ts_ = INT64_MAX;
    is_inited_ = true;
  }
  return ret;
}

int ObDeadLockDetectorMgr::start()
{
  int ret = OB_SUCCESS;
  if (!is_inited_) {
    ret = OB_NOT_INIT;
  } else {
    ObThreadCondGuard guard(scan_cond_);
    if (is_stopping_()) {
      ret = OB_IN_STOP_STATE;
    } else if (ATOMIC_LOAD(&has_set_stop())) {
      ret = lib::Threads::start();
    }
  }
  return ret;
}

void ObDeadLockDetectorMgr::run1()
{
  lib::set_thread_name("DeadLockLocal", 0);
  while (!is_stopping_()) {
    int64_t scan_ts = 0;
    {
      ObThreadCondGuard guard(scan_cond_);
      while (!is_stopping_()) {
        const int64_t now = ObClockGenerator::getRealClock();
        if (next_scan_ts_ <= now) {
          scan_ts = now;
          // A registration can publish an earlier deadline while this scan runs.
          next_scan_ts_ = INT64_MAX;
          break;
        } else if (!tasks_.is_empty()) {
          break;
        } else {
          scan_cond_.wait_us(next_scan_ts_ == INT64_MAX ? 0 : next_scan_ts_ - now);
        }
      }
    }
    if (scan_ts > 0) {
      int64_t earliest = INT64_MAX;
      auto scan = [&](const UserBinaryKey &, ObIDeadLockDetector *node) {
        if (!is_stopping_()) {
          const int64_t next = node->scan_if_due(scan_ts);
          earliest = std::min(earliest, next);
          dispatch_tasks_();
        }
        return !is_stopping_();
      };
      (void)detector_map_.for_each(scan);
      ObThreadCondGuard guard(scan_cond_);
      next_scan_ts_ = std::min(next_scan_ts_, earliest);
    }
    dispatch_tasks_();
  }
  while (!tasks_.is_empty()) {
    Task *task = tasks_.remove_first();
    OB_DELETE(Task, MEMORY_LABEL, task);
  }
}

void ObDeadLockDetectorMgr::stop()
{
  if (is_inited_) {
    ObThreadCondGuard guard(scan_cond_);
    ATOMIC_STORE(&stopping_, true);
    lib::Threads::stop();
    scan_cond_.signal();
  }
}

void ObDeadLockDetectorMgr::destroy()
{
  if (is_inited_) {
    stop();
    wait();
    lib::Threads::destroy();
    detector_map_.destroy();
    scan_cond_.destroy();
    is_inited_ = false;
  }
}

int ObDeadLockDetectorMgr::publish_detector_(const UserBinaryKey &key, ObIDeadLockDetector *detector)
{
  int ret = OB_SUCCESS;
  ObThreadCondGuard guard(scan_cond_);
  const int64_t interval = ::oceanbase::config::_lcl_op_interval();
  if (is_stopping_()) {
    ret = OB_IN_STOP_STATE;
  } else if (interval == 0 || ATOMIC_LOAD(&has_set_stop())) {
    ret = OB_NOT_RUNNING;
  } else {
    const int64_t first_scan = detector->schedule_first_scan(interval);
    ret = detector_map_.insert_and_get(key, detector);
    if (OB_SUCC(ret)) {
      detector_map_.revert(detector);
      if (first_scan < next_scan_ts_) {
        next_scan_ts_ = first_scan;
        scan_cond_.signal();
      }
    }
  }
  return ret;
}

int ObDeadLockDetectorMgr::get_detector_(const UserBinaryKey &user_key,
                                         DetectorRefGuard &detector_guard)
{
  CHECK_INIT();
  CHECK_ARGS(user_key);
  int ret = OB_SUCCESS;
  ObIDeadLockDetector *p_detector = nullptr;

  if (OB_FAIL(detector_map_.get(user_key, p_detector))) {
    // DETECT_LOG(WARN, "detector_map_ get detector failed", KR(ret), K(user_key), KP(p_detector));
  } else {
    detector_guard.set_detector(p_detector);
  }

  return ret;
}

int ObDeadLockDetectorMgr::unregister_key_(const UserBinaryKey &key, const ObIDeadLockDetector *expected)
{
  int ret = OB_SUCCESS;
  DetectorRefGuard ref_guard;
  ObThreadCondGuard guard(scan_cond_);
  if (OB_FAIL(get_detector_(key, ref_guard))) {
  } else if (expected != nullptr && expected != ref_guard.get_detector()) {
    // An expired registration can still be pinned by the scan after its key was reused.
    ret = OB_ENTRY_NOT_EXIST;
  } else {
    ref_guard.get_detector()->retire();
    ret = detector_map_.del(key);
  }
  return ret;
}

int ObDeadLockDetectorMgr::process_lcl_state_(const UserBinaryKey &dest_key,
                                              const int64_t lclv,
                                              const ObLCLLabel &label,
                                              const int64_t send_ts,
                                              const int32_t phase_width_us)
{
  CHECK_INIT();
  CHECK_ARGS(dest_key, lclv, label, send_ts);
  #define PRINT_WRAPPER KR(ret), K(dest_key), K(lclv), K(label), K(send_ts)
  int ret = OB_SUCCESS;
  DetectorRefGuard ref_guard;

  if (OB_FAIL(get_detector_(dest_key, ref_guard))) {
    if (OB_ENTRY_NOT_EXIST == ret) {
      ret = OB_SUCCESS;
    } else {
      DETECT_LOG(WARN, "fail to get detector", PRINT_WRAPPER);
    }
  } else if (OB_FAIL(ref_guard.get_detector()->process_lcl_state(lclv, label, send_ts, phase_width_us))) {
    ObIDeadLockDetector *detector = ref_guard.get_detector();
    DETECT_LOG(WARN, "fail to process lcl state", PRINT_WRAPPER, KP(detector));
  } else {}

  return ret;
  #undef PRINT_WRAPPER
}

int ObDeadLockDetectorMgr::process_cycle_info_(const ObDeadLockCycleInfo &cycle_info)
{
  CHECK_INIT();
  CHECK_ARGS(cycle_info);
  #define PRINT_WRAPPER KR(ret), K(cycle_info)
  int ret = OB_SUCCESS;
  DetectorRefGuard ref_guard;

  (void)check_and_report_cycle_(cycle_info);
  if (OB_FAIL(get_detector_(cycle_info.get_dest_key(), ref_guard))) {
    if (REACH_TIME_INTERVAL(100 * 1000)) {
      // the local resource has been unregistered
      DETECT_LOG(INFO, "dest_resource not in map", PRINT_WRAPPER);
    }
  } else if (OB_FAIL(ref_guard.get_detector()->process_cycle_info(cycle_info))) {
    ObIDeadLockDetector *detector = ref_guard.get_detector();
    DETECT_LOG(WARN, "fail to process cycle info", PRINT_WRAPPER, KP(detector));
  } else {
    // do nothing
  }

  return ret;
  #undef PRINT_WRAPPER
}

int ObDeadLockDetectorMgr::child_has_parent_(const UserBinaryKey &child_key,
                                             const UserBinaryKey &parent_key, bool &has_parent)
{
  DetectorRefGuard child;
  int ret = get_detector_(child_key, child);
  has_parent = false;
  if (ret == OB_ENTRY_NOT_EXIST) {
    ret = OB_SUCCESS;
  } else if (OB_SUCC(ret)) {
    has_parent = child.get_detector()->has_parent(parent_key);
  }
  return ret;
}

int ObDeadLockDetectorMgr::process_parent_notification_(const UserBinaryKey &parent_key,
                                                        const UserBinaryKey &child_key)
{
  CHECK_INIT();
  CHECK_ARGS(parent_key, child_key);
  #define PRINT_WRAPPER KR(ret), KP(p_detector), K(parent_key), K(child_key)
  int ret = OB_SUCCESS;
  ObIDeadLockDetector *p_detector = nullptr;

  const UserBinaryKey &binary_key = parent_key;
  ObDependencyResource resource(child_key);
  bool has_parent = false;
  if (OB_FAIL(child_has_parent_(child_key, parent_key, has_parent))) {
    DETECT_LOG(WARN, "get child detector failed", PRINT_WRAPPER);
    return ret;
  } else if (!has_parent) {
    return OB_SUCCESS;
  }
  if (common::OB_SUCCESS == (ret = detector_map_.get(binary_key, p_detector))) {
    if (OB_FAIL(p_detector->block(resource))) {
      if (OB_ENTRY_EXIST == ret) {
        ret = OB_SUCCESS;
      } else {
        DETECT_LOG(WARN, "block child on existing parent failed", PRINT_WRAPPER);
      }
    }
    detector_map_.revert(p_detector);
  } else if (OB_ENTRY_NOT_EXIST == ret) {
    ret = OB_SUCCESS;
    ObMemAttr attr(MEMORY_LABEL);
    ObDeadLockDetectorMgr *p_deadlock_detector_mgr = ::oceanbase::share::server_service<::oceanbase::share::detector::ObDeadLockDetectorMgr>();
    if (OB_ISNULL(p_deadlock_detector_mgr)) {
      ret = OB_ERR_UNEXPECTED;
      DETECT_LOG(ERROR, "can not get ObDeadLockDetectorMgr", KP(p_deadlock_detector_mgr));
    } else if (OB_FAIL(p_deadlock_detector_mgr->inner_alloc_handle_.inner_factory_.create(binary_key,
                                                            [](const common::ObIArray<ObDetectorInnerReportInfo> &,
                                                               const int64_t) -> int { DETECT_LOG_RET(ERROR, common::OB_ERR_UNEXPECTED, "should not kill inner node");
                                                                                       return common::OB_ERR_UNEXPECTED; },
                                                            [binary_key,attr](ObDetectorUserReportInfo& report_info) -> int {
                                                              ObSharedGuard<char> ptr;
                                                              ptr.assign((char*)"detector", [](char*){});
                                                              report_info.set_module_name(ptr);
                                                              char *buffer = (char*)ob_malloc(sizeof(char) * 128, attr);
                                                              if (OB_NOT_NULL(buffer)) {
                                                                binary_key.to_string(buffer, 128);
                                                                ptr.assign(buffer, [](char* p){ ob_free(p); });
                                                              } else {
                                                                ptr.assign((char*)"inner visitor", [](char*){});
                                                              }
                                                              report_info.set_visitor(ptr);
                                                              ptr.assign((char*)"waiting for child execution", [](char*){});
                                                              report_info.set_resource(ptr);
                                                              return common::OB_SUCCESS;
                                                            },
                                                            ObDetectorPriority(PRIORITY_RANGE::EXTREMELY_HIGH, 0),
                                                            0,
                                                            0,
                                                            true,
                                                            DetectorKind::SYNTHETIC_PARENT,
                                                            p_detector))) {
    } else {
      if (OB_FAIL(p_detector->block(resource)) || OB_FAIL(publish_detector_(binary_key, p_detector))) {
        inner_alloc_handle_.inner_factory_.release(p_detector);
      }
    }
  } else {
    DETECT_LOG(WARN, "get parent detector failed", PRINT_WRAPPER);
  }

  return ret;
  #undef PRINT_WRAPPER
}

int ObDeadLockDetectorMgr::check_and_report_cycle_(
                           const ObDeadLockCycleInfo &cycle_info)
{
  int ret = OB_SUCCESS;
  if (cycle_info.get_collected_info().empty()) {
    ret = OB_INVALID_ARGUMENT;
  } else {
    const ObDetectorInnerReportInfo &organizer = cycle_info.get_collected_info().at(0);
    if (organizer.get_user_key() == cycle_info.get_dest_key()) {
      uint64_t cycle_hash = calculate_cycle_hash_(cycle_info);
      if (OB_FAIL(check_and_record_cycle_hash_(cycle_hash))) {
      } else {
        if (OB_FAIL(ObDeadLockInnerTableService::
                    insert_all(cycle_info.get_collected_info()))) {
        } else {
          DETECT_LOG(INFO, "report inner table success", K(cycle_info));
        }
      }
    }
  }
  return ret;
}

uint64_t ObDeadLockDetectorMgr::calculate_cycle_hash_(
                                const ObDeadLockCycleInfo &cycle_info)
{
  uint64_t hash = 0;
  const ObArray<ObDetectorInnerReportInfo> &collected_info = cycle_info.get_collected_info();
  for (int64_t idx = 0; idx < collected_info.count(); ++idx) {
    const uint64_t id = collected_info.at(idx).get_detector_id();
    hash = murmurhash(&id, sizeof(id), hash);
  }
  return hash;
}

template<typename T, int POW_OF_2 = 7>
class LimitRecordBuffer
{
  static_assert(POW_OF_2<=20,
                "slots defined more than 2^20=1048576, be sure you want so many slots");
public:
  LimitRecordBuffer() : begin_(0), end_(0) {}
  int check_and_push(const T &element) {
    int ret = OB_SUCCESS;
    ObSpinLockGuard guard(lock_);
    uint64_t idx = begin_;
    for (; idx < end_ && OB_SUCC(ret); ++idx) {
      if (buffer_[real_idx_(idx)] == element) {
        ret = OB_ENTRY_EXIST;
      }
    }
    if (idx == end_) {// not exist
      buffer_[real_idx_(end_++)] = element;
      if (end_ - begin_ > NUM_OF_SLOTS) {
        begin_ = end_ - NUM_OF_SLOTS;
      }
    }
    return ret;
  }
private:
  static constexpr const uint64_t NUM_OF_SLOTS = 1L << POW_OF_2;
  static constexpr const uint64_t MASK = NUM_OF_SLOTS - 1;
  inline uint64_t real_idx_(const uint64_t logic_idx) {
    return (logic_idx & MASK);
  }
  uint64_t begin_;
  uint64_t end_;
  ObSpinLock lock_;
  T buffer_[NUM_OF_SLOTS];
};

int ObDeadLockDetectorMgr::check_and_record_cycle_hash_(const uint64_t hash)
{
  static LimitRecordBuffer<uint64_t> reported_cycle_record;
  return reported_cycle_record.check_and_push(hash);
}

}// detector
}// share
}// oceanbase
