// Copyright (c) 2018 Intel Corporation
// Copyright (c) 2023 Davide Faconti
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <algorithm>
#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>
#include <rclcpp/allocator/allocator_common.hpp>
#include "behaviortree_cpp/action_node.h"
#include "behaviortree_cpp/bt_factory.h"
#include "rclcpp_action/rclcpp_action.hpp"

#include "behaviortree_ros2/ros_node_params.hpp"

namespace BT
{

enum ActionNodeErrorCode
{
  SERVER_UNREACHABLE,
  SEND_GOAL_TIMEOUT,
  GOAL_REJECTED_BY_SERVER,
  ACTION_ABORTED,
  ACTION_CANCELLED,
  INVALID_GOAL,
  INVALID_RESULT,
  RESULT_TIMEOUT
};

inline const char* toStr(const ActionNodeErrorCode& err)
{
  switch(err)
  {
    case SERVER_UNREACHABLE:
      return "SERVER_UNREACHABLE";
    case SEND_GOAL_TIMEOUT:
      return "SEND_GOAL_TIMEOUT";
    case GOAL_REJECTED_BY_SERVER:
      return "GOAL_REJECTED_BY_SERVER";
    case ACTION_ABORTED:
      return "ACTION_ABORTED";
    case ACTION_CANCELLED:
      return "ACTION_CANCELLED";
    case INVALID_GOAL:
      return "INVALID_GOAL";
    case INVALID_RESULT:
      return "INVALID_RESULT";
    case RESULT_TIMEOUT:
      return "RESULT_TIMEOUT";
  }
  return nullptr;
}

/**
 * @brief Abstract class to wrap rclcpp_action::Client<>
 *
 * For instance, given the type AddTwoInts described in this tutorial:
 * https://docs.ros.org/en/humble/Tutorials/Intermediate/Writing-an-Action-Server-Client/Cpp.html
 *
 * the corresponding wrapper would be:
 *
 * class FibonacciNode: public RosActionNode<action_tutorials_interfaces::action::Fibonacci>
 *
 * RosActionNode will try to be non-blocking for the entire duration of the call.
 * The derived class must reimplement the virtual methods as described below.
 * The caller must continuously spin the ROS node on a separate thread, including
 * while the tree is halted, so that cancellation and late replies are processed.
 *
 * The name of the action will be determined as follows:
 *
 * 1. If a value is passes in the InputPort "action_name", use that
 * 2. Otherwise, use the value in RosNodeParams::default_port_value
 */
template <class ActionT>
class RosActionNode : public BT::ActionNodeBase
{
public:
  // Type definitions
  using ActionType = ActionT;
  using ActionClient = typename rclcpp_action::Client<ActionT>;
  using ActionClientPtr = std::shared_ptr<ActionClient>;
  using Goal = typename ActionT::Goal;
  using GoalHandle = typename rclcpp_action::ClientGoalHandle<ActionT>;
  using WrappedResult = typename rclcpp_action::ClientGoalHandle<ActionT>::WrappedResult;
  using Feedback = typename ActionT::Feedback;

  /** To register this class into the factory, use:
   *
   *    factory.registerNodeType<>(node_name, params);
   *
   */
  explicit RosActionNode(const std::string& instance_name, const BT::NodeConfig& conf,
                         const RosNodeParams& params);

  virtual ~RosActionNode()
  {
    retireCallbacks();
  }

  /**
   * @brief Any subclass of RosActionNode that has ports must implement a
   * providedPorts method and call providedBasicPorts in it.
   *
   * @param addition Additional ports to add to BT port list
   * @return PortsList containing basic ports along with node-specific ports
   */
  static PortsList providedBasicPorts(PortsList addition)
  {
    PortsList basic = { InputPort<std::string>("action_name", "", "Action server name") };
    basic.insert(addition.begin(), addition.end());
    return basic;
  }

  /**
   * @brief Creates list of BT ports
   * @return PortsList Containing basic ports along with node-specific ports
   */
  static PortsList providedPorts()
  {
    return providedBasicPorts({});
  }

  /// @brief  Callback executed when the node is halted. Note that cancelGoal()
  /// is done automatically.
  virtual void onHalt()
  {}

  /** setGoal s a callback that allows the user to set
   *  the goal message (ActionT::Goal).
   *
   * @param goal  the goal to be sent to the action server.
   *
   * @return false if the request should not be sent. In that case,
   * RosActionNode::onFailure(INVALID_GOAL) will be called.
   */
  virtual bool setGoal(Goal& goal) = 0;

  /** Callback invoked when the result is received by the server.
   * It is up to the user to define if the action returns SUCCESS or FAILURE.
   */
  virtual BT::NodeStatus onResultReceived(const WrappedResult& result) = 0;

  /// Preserve terminal abort details without changing success or cancellation handling.
  virtual BT::NodeStatus onAborted(const WrappedResult& /*result*/)
  {
    return onFailure(ACTION_ABORTED);
  }

  /** Callback invoked on the tick thread for each received feedback message.
   * It generally returns RUNNING, but the user can also use this callback to cancel the
   * current action and return SUCCESS or FAILURE.
   */
  virtual BT::NodeStatus onFeedback(const std::shared_ptr<const Feedback> /*feedback*/)
  {
    return NodeStatus::RUNNING;
  }

  /** Callback invoked when something goes wrong.
   * It must return either SUCCESS or FAILURE.
   */
  virtual BT::NodeStatus onFailure(ActionNodeErrorCode /*error*/)
  {
    return NodeStatus::FAILURE;
  }

  /// Method used to send a request to the Action server to cancel the current goal
  void cancelGoal();

  /// The default halt() implementation will call cancelGoal if necessary.
  void halt() override;

  NodeStatus tick() override;

  /// Can be used to change the name of the action programmatically
  void setActionName(const std::string& action_name);

protected:
  // Per-send result remains available after halt, before feedback and after server expiry.
  std::shared_future<WrappedResult> goalResultFuture() const
  {
    return callback_state_ ? callback_state_->result_future : std::shared_future<WrappedResult>{};
  }

  struct ActionClientInstance
  {
    ActionClientInstance(std::shared_ptr<rclcpp::Node> node,
                         const std::string& action_name);

    ActionClientPtr action_client;
    rclcpp::CallbackGroup::SharedPtr callback_group;
  };

  static std::mutex& getMutex()
  {
    static std::mutex action_client_mutex;
    return action_client_mutex;
  }

  rclcpp::Logger logger()
  {
    if(auto node = node_.lock())
    {
      return node->get_logger();
    }
    return rclcpp::get_logger("RosActionNode");
  }

  rclcpp::Time now()
  {
    if(auto node = node_.lock())
    {
      return node->now();
    }
    return rclcpp::Clock(RCL_ROS_TIME).now();
  }

  using ClientsRegistry =
      std::unordered_map<std::string, std::weak_ptr<ActionClientInstance>>;
  // contains the fully-qualified name of the node and the name of the client
  static ClientsRegistry& getRegistry()
  {
    static ClientsRegistry action_clients_registry;
    return action_clients_registry;
  }

  std::weak_ptr<rclcpp::Node> node_;
  std::shared_ptr<ActionClientInstance> client_instance_;
  std::string action_name_;
  bool action_name_should_be_checked_ = false;
  const std::chrono::milliseconds server_timeout_;
  const std::chrono::milliseconds wait_for_server_timeout_;

private:
  // Each send owns its inbox. ROS callbacks only deliver data and wake the tree;
  // the tick thread owns goal handles and invokes the derived node's hooks.
  struct CallbackState
  {
    std::mutex mutex;
    RosActionNode* owner;
    std::vector<std::shared_ptr<const Feedback>> feedback;
    std::optional<WrappedResult> result;
    std::promise<WrappedResult> result_promise;
    std::shared_future<WrappedResult> result_future = result_promise.get_future().share();
    bool result_delivered = false;
    typename GoalHandle::WeakPtr accepted_handle;
    bool cancel_on_accept = false;
  };

  void retireCallbacks()
  {
    if(callback_state_)
    {
      std::lock_guard<std::mutex> lock(callback_state_->mutex);
      callback_state_->owner = nullptr;
      callback_state_->feedback.clear();
    }
  }

  bool resultReceived()
  {
    std::lock_guard<std::mutex> lock(callback_state_->mutex);
    return callback_state_->result && goal_handle_ &&
           callback_state_->result->goal_id == goal_handle_->get_goal_id();
  }

  static void cancelAcceptedGoal(const std::shared_ptr<CallbackState>& state,
                                 const ActionClientPtr& client,
                                 const typename GoalHandle::SharedPtr& handle)
  {
    try
    {
      client->async_cancel_goal(handle);
    }
    catch(const rclcpp_action::exceptions::UnknownGoalHandleError&)
    {
      std::lock_guard<std::mutex> lock(state->mutex);
      if(!state->result)
      {
        throw;
      }
    }
  }

  void cancelOnAcceptance()
  {
    typename GoalHandle::SharedPtr accepted;
    {
      std::lock_guard<std::mutex> lock(callback_state_->mutex);
      callback_state_->cancel_on_accept = true;
      accepted = callback_state_->accepted_handle.lock();
    }
    if(accepted)
    {
      cancelAcceptedGoal(callback_state_, client_instance_->action_client, accepted);
    }
  }

  std::shared_ptr<CallbackState> callback_state_;
  std::shared_future<typename GoalHandle::SharedPtr> future_goal_handle_;
  typename GoalHandle::SharedPtr goal_handle_;

  rclcpp::Time time_goal_sent_;
  NodeStatus on_feedback_state_change_;
  bool goal_received_;
  std::optional<std::chrono::steady_clock::time_point> terminal_status_since_;

  bool createClient(const std::string& action_name);
};

//----------------------------------------------------------------
//---------------------- DEFINITIONS -----------------------------
//----------------------------------------------------------------

template <class T>
RosActionNode<T>::ActionClientInstance::ActionClientInstance(
    std::shared_ptr<rclcpp::Node> node, const std::string& action_name)
{
  RCLCPP_DEBUG(node->get_logger(), "Creating callback group for action: %s", action_name.c_str());
  callback_group =
      node->create_callback_group(rclcpp::CallbackGroupType::MutuallyExclusive);
  action_client = rclcpp_action::create_client<T>(node, action_name, callback_group);
  RCLCPP_DEBUG(node->get_logger(), "Created action client for: %s", action_name.c_str());
}

template <class T>
inline RosActionNode<T>::RosActionNode(const std::string& instance_name,
                                       const NodeConfig& conf,
                                       const RosNodeParams& params)
  : BT::ActionNodeBase(instance_name, conf)
  , node_(params.nh)
  , server_timeout_(params.server_timeout)
  , wait_for_server_timeout_(params.wait_for_server_timeout)
{
  // Three cases:
  // - we use the default action_name in RosNodeParams when port is empty
  // - we use the action_name in the port and it is a static string.
  // - we use the action_name in the port and it is blackboard entry.

  // check port remapping
  auto portIt = config().input_ports.find("action_name");
  if(portIt != config().input_ports.end())
  {
    const std::string& bb_service_name = portIt->second;

    if(isBlackboardPointer(bb_service_name))
    {
      // unknown value at construction time. Postpone to tick
      action_name_should_be_checked_ = true;
    }
    else if(!bb_service_name.empty())
    {
      // "hard-coded" name in the bb_service_name. Use it.
      createClient(bb_service_name);
    }
  }
  // no port value or it is empty. Use the default value
  if(!client_instance_ && !params.default_port_value.empty())
  {
    createClient(params.default_port_value);
  }
}

template <class T>
inline bool RosActionNode<T>::createClient(const std::string& action_name)
{
  if(action_name.empty())
  {
    throw RuntimeError("action_name is empty");
  }

  std::unique_lock lk(getMutex());
  auto node = node_.lock();
  if(!node)
  {
    throw RuntimeError("The ROS node went out of scope. RosNodeParams doesn't take the "
                       "ownership of the node.");
  }
  const auto client_key = std::string(node->get_fully_qualified_name()) + "/" + action_name;

  auto& registry = getRegistry();
  auto it = registry.find(client_key);
  if(it == registry.end() || it->second.expired())
  {
    client_instance_ = std::make_shared<ActionClientInstance>(node, action_name);
    registry.insert_or_assign(client_key, client_instance_);
  }
  else
  {
    client_instance_ = it->second.lock();
  }

  action_name_ = action_name;

  bool found =
      client_instance_->action_client->wait_for_action_server(wait_for_server_timeout_);
  if(!found)
  {
    RCLCPP_ERROR(logger(), "%s: Action server with name '%s' is not reachable.",
                 name().c_str(), action_name_.c_str());
  }
  return found;
}

template <class T>
inline void RosActionNode<T>::setActionName(const std::string& action_name)
{
  action_name_ = action_name;
  createClient(action_name);
}

template <class T>
inline NodeStatus RosActionNode<T>::tick()
{
  if(!rclcpp::ok())
  {
    halt();
    return NodeStatus::FAILURE;
  }

  // First, check if the action_client_ is valid and that the name of the
  // action_name in the port didn't change.
  // otherwise, create a new client
  if(!client_instance_ ||
     (status() == NodeStatus::IDLE && action_name_should_be_checked_))
  {
    std::string action_name;
    getInput("action_name", action_name);
    if(action_name_ != action_name)
    {
      createClient(action_name);
    }
  }

  if(!client_instance_)
  {
    throw BT::RuntimeError("RosActionNode: no client was specified neither as default or "
                           "in the ports");
  }

  auto& action_client = client_instance_->action_client;

  //------------------------------------------
  auto Finish = [this](NodeStatus status) {
    if(!isStatusCompleted(status))
    {
      throw LogicError("RosActionNode: the callback must return either SUCCESS nor "
                       "FAILURE");
    }
    retireCallbacks();
    return status;
  };

  // first step to be done only at the beginning of the Action
  if(status() == BT::NodeStatus::IDLE)
  {
    setStatus(NodeStatus::RUNNING);

    goal_received_ = false;
    goal_handle_.reset();
    future_goal_handle_ = {};
    on_feedback_state_change_ = NodeStatus::RUNNING;
    terminal_status_since_.reset();
    retireCallbacks();
    callback_state_ = std::make_shared<CallbackState>();
    callback_state_->owner = this;

    Goal goal;

    if(!setGoal(goal))
    {
      return Finish(onFailure(INVALID_GOAL));
    }

    typename ActionClient::SendGoalOptions goal_options;

    //--------------------
    goal_options.feedback_callback =
        [state = callback_state_](typename GoalHandle::SharedPtr,
               const std::shared_ptr<const Feedback> feedback) {
          std::lock_guard<std::mutex> lock(state->mutex);
          if(state->owner)
          {
            state->feedback.push_back(feedback);
            state->owner->emitWakeUpSignal();
          }
        };
    //--------------------
    goal_options.result_callback = [state = callback_state_](const WrappedResult& result) {
      std::lock_guard<std::mutex> lock(state->mutex);
      state->result = result;
      if(!state->result_delivered)
      {
        state->result_promise.set_value(result);
        state->result_delivered = true;
      }
      if(state->owner)
      {
        state->owner->emitWakeUpSignal();
      }
    };
    //--------------------
    goal_options.goal_response_callback =
        [state = callback_state_, client = std::weak_ptr<ActionClient>(action_client),
         log = logger()](typename GoalHandle::SharedPtr const handle) {
          if(!handle)
          {
            RCLCPP_ERROR(log, "Goal was rejected by server");
            std::lock_guard<std::mutex> lock(state->mutex);
            if(!state->result_delivered)
            {
              state->result_promise.set_exception(
                  std::make_exception_ptr(std::runtime_error("Goal was rejected by server")));
              state->result_delivered = true;
            }
          }
          else
          {
            RCLCPP_DEBUG(log, "Goal accepted by server, waiting for result");
            bool cancel;
            {
              std::lock_guard<std::mutex> lock(state->mutex);
              state->accepted_handle = handle;
              cancel = state->cancel_on_accept;
            }
            if(cancel)
            {
              if(auto active_client = client.lock())
              {
                try
                {
                  cancelAcceptedGoal(state, active_client, handle);
                }
                catch(const std::exception& error)
                {
                  RCLCPP_ERROR(log, "Failed to cancel a late accepted goal: %s", error.what());
                }
              }
            }
          }
        };
    //--------------------
    // Check if server is ready
    if(!action_client->action_server_is_ready())
    {
      return Finish(onFailure(SERVER_UNREACHABLE));
    }

    future_goal_handle_ = action_client->async_send_goal(goal, goal_options);
    time_goal_sent_ = now();

    return NodeStatus::RUNNING;
  }

  if(status() == NodeStatus::RUNNING)
  {
    std::unique_lock<std::mutex> lock(getMutex());
    // FIRST case: check if the goal request has a timeout
    if(!goal_received_)
    {
      auto nodelay = std::chrono::milliseconds(0);
      auto timeout =
          rclcpp::Duration::from_seconds(double(server_timeout_.count()) / 1000);

      if(future_goal_handle_.wait_for(nodelay) != std::future_status::ready)
      {
        if((now() - time_goal_sent_) > timeout)
        {
          cancelOnAcceptance();
          return Finish(onFailure(SEND_GOAL_TIMEOUT));
        }
        else
        {
          return NodeStatus::RUNNING;
        }
      }
      else
      {
        goal_received_ = true;
        goal_handle_ = future_goal_handle_.get();
        future_goal_handle_ = {};

        if(!goal_handle_)
        {
          return Finish(onFailure(GOAL_REJECTED_BY_SERVER));
        }
      }
    }

    std::vector<std::shared_ptr<const Feedback>> feedback;
    std::optional<WrappedResult> result;
    {
      std::lock_guard<std::mutex> callback_lock(callback_state_->mutex);
      feedback = std::move(callback_state_->feedback);
      result = callback_state_->result;
    }
    for(const auto& message : feedback)
    {
      on_feedback_state_change_ = onFeedback(message);
      if(on_feedback_state_change_ == NodeStatus::IDLE)
      {
        throw std::logic_error("onFeedback must not return IDLE");
      }
      if(on_feedback_state_change_ != NodeStatus::RUNNING)
      {
        break;
      }
    }

    // SECOND case: onFeedback requested a stop
    if(on_feedback_state_change_ != NodeStatus::RUNNING)
    {
      cancelGoal();
      return Finish(on_feedback_state_change_);
    }
    // THIRD case: result received, requested a stop
    if(result && result->goal_id == goal_handle_->get_goal_id())
    {
      if(result->code == rclcpp_action::ResultCode::ABORTED)
      {
        return Finish(onAborted(*result));
      }
      else if(result->code == rclcpp_action::ResultCode::CANCELED)
      {
        return Finish(onFailure(ACTION_CANCELLED));
      }
      else if(result->code == rclcpp_action::ResultCode::SUCCEEDED)
      {
        return Finish(onResultReceived(*result));
      }
      return Finish(onFailure(INVALID_RESULT));
    }

    // A terminal status is not a substitute for the action's result payload.
    // Bound only this delivery gap; legitimately executing goals may take longer.
    const auto goal_status = goal_handle_->get_status();
    if(goal_status == action_msgs::msg::GoalStatus::STATUS_SUCCEEDED ||
       goal_status == action_msgs::msg::GoalStatus::STATUS_ABORTED ||
       goal_status == action_msgs::msg::GoalStatus::STATUS_CANCELED)
    {
      const auto now = std::chrono::steady_clock::now();
      if(!terminal_status_since_)
      {
        terminal_status_since_ = now;
      }
      if(now - *terminal_status_since_ >= server_timeout_)
      {
        return Finish(onFailure(RESULT_TIMEOUT));
      }
    }
  }
  return NodeStatus::RUNNING;
}

template <class T>
inline void RosActionNode<T>::halt()
{
  if(status() == BT::NodeStatus::RUNNING)
  {
    try
    {
      cancelGoal();
    }
    catch(...)
    {
      retireCallbacks();
      throw;
    }
    retireCallbacks();
    onHalt();
  }
}

template <class T>
inline void RosActionNode<T>::cancelGoal()
{
  auto wait_for_future = [&](auto& future) {
    // The owning executor completes the future independently of tree ticks.
    // Bound each wait so ROS shutdown still interrupts cancellation promptly.
    using Clock = std::chrono::steady_clock;
    const auto deadline = Clock::now() + server_timeout_;
    const auto poll_interval = Clock::duration(std::chrono::milliseconds(100));
    while(future.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready)
    {
      if(!rclcpp::ok())
      {
        return rclcpp::FutureReturnCode::INTERRUPTED;
      }
      const auto now = Clock::now();
      if(server_timeout_.count() >= 0 && now >= deadline)
      {
        return rclcpp::FutureReturnCode::TIMEOUT;
      }
      const auto wait_time = server_timeout_.count() < 0 ? poll_interval :
                            std::min(poll_interval, deadline - now);
      future.wait_for(wait_time);
    }
    return rclcpp::FutureReturnCode::SUCCESS;
  };

  if(!goal_handle_)
  {
    if(future_goal_handle_.valid())
    {
      // Here the discussion is if we should block or put a timer for the waiting
      auto ret = wait_for_future(future_goal_handle_);
      if(ret != rclcpp::FutureReturnCode::SUCCESS)
      {
        // Stop still owns a request whose acceptance arrives after this wait.
        cancelOnAcceptance();
        return;
      }
      else
      {
        goal_handle_ = future_goal_handle_.get();
        future_goal_handle_ = {};
      }
    }
    else
    {
      RCLCPP_WARN(logger(), "cancelGoal called on an empty goal_handle");
      return;
    }
  }

  auto& action_client = client_instance_->action_client;

  // A fast goal can finish before the tree ticks again. ROS has already retired
  // its handle in that case; do not query or cancel that completed goal.
  if(!goal_handle_ || resultReceived())
  {
    return;
  }

  std::shared_future<WrappedResult> future_result;
  std::shared_future<typename ActionClient::CancelResponse::SharedPtr> future_cancel;
  try
  {
    future_result = action_client->async_get_result(goal_handle_);
    future_cancel = action_client->async_cancel_goal(goal_handle_);
  }
  catch(const rclcpp_action::exceptions::UnknownGoalHandleError&)
  {
    // Completion can race the two client calls above.
    if(resultReceived())
    {
      return;
    }
    throw;
  }

  constexpr auto SUCCESS = rclcpp::FutureReturnCode::SUCCESS;

  if(wait_for_future(future_cancel) != SUCCESS)
  {
    RCLCPP_ERROR(logger(), "Failed to cancel action server for [%s]",
                 action_name_.c_str());
  }

  if(wait_for_future(future_result) != SUCCESS)
  {
    RCLCPP_ERROR(logger(), "Failed to get result call failed :( for [%s]",
                 action_name_.c_str());
  }
}

}  // namespace BT
