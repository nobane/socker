#[macro_export]
macro_rules! protocol {
   (
       pub mod $protocol_name:ident {
           $(
               $(#[$command_attr:meta])*
               $command:ident $(<$($command_lifetime:lifetime),*>)?
               $( ( $tuple_ty:ty ) )? $( {
                   $(
                       $(#[$command_field_attr:meta])*
                       $command_field:ident : $command_field_ty:ty
                   ),* $(,)?
               } )?
               $(->
                   $(#[$reply_attr:meta])*
                   {
                       $(
                           $(#[$reply_field_attr:meta])*
                           $reply_field:ident : $reply_field_ty:ty
                       ),* $(,)?
                   }
               )?
               $(return $plain_reply:ty)?
           );* $(;)?
       }
   ) => {
       $crate::rpc::paste! {
           pub mod $protocol_name {
               use super::*;

               /*──── command / reply structs ───────────────────────────*/
               $(
                   pub mod $command {
                       use super::*;

                       $crate::rpc::protocol!(@request_struct
                           $(#[$command_attr])*
                           Request $(<$($command_lifetime),*>)?
                           $( ( $tuple_ty ) )?
                           $( {
                               $(
                                   $(#[$command_field_attr])*
                                   $command_field : $command_field_ty
                               ),*
                           } )?
                       );

                       // Handle structured reply separately
                       $crate::rpc::protocol!(@maybe_response_struct
                           $command
                           $(-> $(#[$reply_attr])* {
                               $(
                                   $(#[$reply_field_attr])*
                                   $reply_field : $reply_field_ty
                               ),*
                           })?
                           $(return $plain_reply)?
                       );

                       /*──── send function for this command ────────────*/
                       $crate::rpc::protocol!(@send_fn
                           $command $(<$($command_lifetime),*>)?
                           $( ( $tuple_ty ) )?
                           $( {
                               $(
                                   $command_field : $command_field_ty
                               ),*
                           } )?
                           $(-> {
                               $(
                                   $reply_field : $reply_field_ty
                               ),*
                           })?
                           $(return $plain_reply)?
                       );
                   }
               )*

               /*──── request wrapper enum ──────────────────────────────*/
               #[derive( $crate::rpc::Serialize, $crate::rpc::Deserialize)]
               pub enum Requests {
                   $(
                       [<$command:camel>]($command::Request $(<$($command_lifetime),*>)?),
                   )*
               }

               /*──── send trait for type-safe dispatch ─────────────────*/
               pub trait SendMessage: $crate::rpc::DeserializeOwned {
                   type Response: $crate::rpc::DeserializeOwned;
                   fn into_request(self) -> Requests;
                   fn has_response() -> bool;
               }

               $(
                   impl $(<$($command_lifetime),*>)? SendMessage for $command::Request $(<$($command_lifetime),*>)? {
                       type Response = $crate::rpc::protocol!(@reply_ty
                           $command
                           $(-> { $($reply_field : $reply_field_ty),* })?
                           $(return $plain_reply)?
                       );
                       fn into_request(self) -> Requests {
                           Requests::[<$command:camel>](self)
                       }
                       fn has_response() -> bool {
                           $crate::rpc::protocol!(@has_response
                               $(-> { $($reply_field : $reply_field_ty),* })?
                               $(return $plain_reply)?
                           )
                       }
                   }
               )*

               /*──── .send() methods on each command struct ────────────*/
               $(
                   impl $(<$($command_lifetime),*>)? $command::Request $(<$($command_lifetime),*>)? {
                       pub async fn send(self, sender: &Sender) -> anyhow::Result<
                           $crate::rpc::protocol!(@reply_ty
                               $command
                               $(-> { $($reply_field : $reply_field_ty),* })?
                               $(return $plain_reply)?
                           )
                       > {
                           sender.send(self).await
                       }
                   }
               )*

               /*──── protocol sender ────────────────────────────────────*/
               #[derive(Clone)]
               pub struct Sender {
                   peer: $crate::rpc::RpcPeer
               }

               pub type Client = $crate::rpc::RpcClient<Sender>;

               impl $crate::rpc::SendRpcProtocol for Sender {
                   fn new(peer: $crate::rpc::RpcPeer) -> Self {
                       Self { peer }
                   }
               }

               impl Sender {
                   pub fn new(peer: $crate::rpc::RpcPeer) -> Self {
                       <Self as $crate::rpc::SendRpcProtocol>::new(peer)
                   }

                   pub fn peer_id(&self) -> &String {
                       self.peer.peer_id()
                   }

                   pub async fn send<M>(&self, message: M) -> anyhow::Result<M::Response>
                   where
                       M: SendMessage,
                   {
                       let request = message.into_request();
                       if M::has_response() {
                           self.peer.send_message_with_response(&request).await
                       } else {
                           self.peer.send_message(&request).await?;
                           unsafe { std::mem::zeroed() }
                       }
                   }

                   /*──── convenience methods for each command ──────────────*/
                   $(
                       $crate::rpc::protocol!(@sender_method
                           $command $(<$($command_lifetime),*>)?
                           $( ( $tuple_ty ) )?
                           $( {
                               $(
                                   $command_field : $command_field_ty
                               ),*
                           } )?
                           $(-> {
                               $(
                                   $reply_field : $reply_field_ty
                               ),*
                           })?
                           $(return $plain_reply)?
                       );
                   )*
               }

               /*──── AsRef implementation for Client ───────────────────*/
               impl AsRef<Sender> for Client {
                   fn as_ref(&self) -> &Sender {
                       &self.sender
                   }
               }

               /*──── user-implemented handler trait ────────────────────*/
               pub trait Receive: Clone + Send + Sync + 'static {
                   $(
                       $crate::rpc::protocol!(@handler_fn
                           $command $(<$($command_lifetime),*>)?
                           $( ( $tuple_ty ) )?
                           $( {
                               $(
                                   $command_field : $command_field_ty
                               ),*
                           } )?
                           $(-> {
                               $(
                                   $reply_field : $reply_field_ty
                               ),*
                           })?
                           $(return $plain_reply)?
                       );
                   )*

                   fn into_receiver(self) -> Receiver<Self>
                   where
                       Self: Sized,
                   {
                       Receiver::new(self)
                   }
               }

               /*──── protocol receiver ──────────────────────────────────*/
               #[derive(Clone)]
               pub struct Receiver<R: Receive> {
                   handler: R,
               }

               impl<R: Receive> std::fmt::Debug for Receiver<R> {
                   fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                       f.debug_struct(stringify!(Receiver)).finish()
                   }
               }

               impl<R: Receive + 'static> Receiver<R> {
                   pub fn new(handler: R) -> Self {
                       Self { handler }
                   }

                   pub fn handler(&self) -> &R {
                       &self.handler
                   }
               }

               impl<R: Receive + 'static> $crate::rpc::ReceiveRpcProtocol for Receiver<R> {
                   async fn handle_packet(
                       &self,
                       peer: &$crate::SocketPeer,
                       buf: Vec<u8>,
                   ) -> anyhow::Result<Option<Vec<u8>>> {
                       let request_wrapper: Requests = $crate::rpc::bincode::deserialize(&buf)?;
                       let handler = self.handler.clone();

                       match request_wrapper {
                           $(
                               Requests::[<$command:camel>](request) => {
                                   $crate::rpc::protocol!(@handler_body
                                       handler,
                                       request,
                                       $command
                                       $( ( $tuple_ty ) )?
                                       $( {
                                           $(
                                               $command_field : $command_field_ty
                                           ),*
                                       } )?
                                       $(-> {
                                           $(
                                               $reply_field : $reply_field_ty
                                           ),*
                                       })?
                                       $(return $plain_reply)?
                                   )
                               }
                           )*
                       }
                   }
               }
           }
       }
   };

   /* helper: request struct definition with tuple syntax */
   (@request_struct $(#[$attr:meta])* Request $(<$($lifetime:lifetime),*>)? ( $tuple_ty:ty )) => {
       $(#[$attr])*
       #[derive( $crate::rpc::Serialize, $crate::rpc::Deserialize)]
       pub struct Request $(<$($lifetime),*>)? (pub $tuple_ty);
   };

   /* helper: request struct definition with named fields */
   (@request_struct $(#[$attr:meta])* Request $(<$($lifetime:lifetime),*>)? { $($(#[$field_attr:meta])* $field:ident : $ft:ty),+ }) => {
       $(#[$attr])*
       #[derive( $crate::rpc::Serialize, $crate::rpc::Deserialize)]
       pub struct Request $(<$($lifetime),*>)? {
           $($(#[$field_attr])* pub $field: $ft,)+
       }
   };

   /* helper: request struct definition with no fields (unit struct) */
   (@request_struct $(#[$attr:meta])* Request $(<$($lifetime:lifetime),*>)?) => {
       $(#[$attr])*
       #[derive( $crate::rpc::Serialize, $crate::rpc::Deserialize)]
       pub struct Request $(<$($lifetime),*>)? ;
   };

   /* helper: conditionally generate response struct */
   (@maybe_response_struct $command:ident -> $(#[$attr:meta])* { $($(#[$field_attr:meta])* $field:ident : $ft:ty),* }) => {
       $(#[$attr])*
       #[derive( $crate::rpc::Serialize, $crate::rpc::Deserialize)]
       pub struct Response {
           $($(#[$field_attr])* pub $field: $ft,)*
       }
   };

   (@maybe_response_struct $command:ident return $plain_reply:ty) => {
       // No Response struct needed for plain return types
   };

   (@maybe_response_struct $command:ident) => {
       // No Response struct needed for unit return
   };

   /* helper: generate send function for each command module */
   // Command with lifetimes, tuple struct, and structured response
   (@send_fn $command:ident<$($command_lifetime:lifetime),*> ( $tuple_ty:ty ) -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       pub async fn send<$($command_lifetime),*, S: AsRef<super::Sender>>(
           sender: S,
           arg: $tuple_ty,
       ) -> anyhow::Result<Response> {
           Request(arg).send(sender.as_ref()).await
       }
   };

   // Command with lifetimes, tuple struct, and plain return
   (@send_fn $command:ident<$($command_lifetime:lifetime),*> ( $tuple_ty:ty ) return $plain_reply:ty) => {
       pub async fn send<$($command_lifetime),*, S: AsRef<super::Sender>>(
           sender: S,
           arg: $tuple_ty,
       ) -> anyhow::Result<$plain_reply> {
           Request(arg).send(sender.as_ref()).await
       }
   };

   // Command with lifetimes, tuple struct, no response
   (@send_fn $command:ident<$($command_lifetime:lifetime),*> ( $tuple_ty:ty )) => {
       pub async fn send<$($command_lifetime),*, S: AsRef<super::Sender>>(
           sender: S,
           arg: $tuple_ty,
       ) -> anyhow::Result<()> {
           Request(arg).send(sender.as_ref()).await
       }
   };

   // Command with tuple struct and structured response
   (@send_fn $command:ident ( $tuple_ty:ty ) -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       pub async fn send<S: AsRef<super::Sender>>(
           sender: S,
           arg: $tuple_ty,
       ) -> anyhow::Result<Response> {
           Request(arg).send(sender.as_ref()).await
       }
   };

   // Command with tuple struct and plain return
   (@send_fn $command:ident ( $tuple_ty:ty ) return $plain_reply:ty) => {
       pub async fn send<S: AsRef<super::Sender>>(
           sender: S,
           arg: $tuple_ty,
       ) -> anyhow::Result<$plain_reply> {
           Request(arg).send(sender.as_ref()).await
       }
   };

   // Command with tuple struct, no response
   (@send_fn $command:ident ( $tuple_ty:ty )) => {
       pub async fn send<S: AsRef<super::Sender>>(
           sender: S,
           arg: $tuple_ty,
       ) -> anyhow::Result<()> {
           Request(arg).send(sender.as_ref()).await
       }
   };

   // Command with lifetimes, fields, and structured response
   (@send_fn $command:ident<$($command_lifetime:lifetime),*> { $($command_field:ident : $command_field_ty:ty),* } -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       pub async fn send<$($command_lifetime),*, S: AsRef<super::Sender>>(
           sender: S,
           $($command_field: $command_field_ty,)*
       ) -> anyhow::Result<Response> {
           Request { $($command_field,)* }.send(sender.as_ref()).await
       }
   };

   // Command with lifetimes, fields, and plain return
   (@send_fn $command:ident<$($command_lifetime:lifetime),*> { $($command_field:ident : $command_field_ty:ty),* } return $plain_reply:ty) => {
       pub async fn send<$($command_lifetime),*, S: AsRef<super::Sender>>(
           sender: S,
           $($command_field: $command_field_ty,)*
       ) -> anyhow::Result<$plain_reply> {
           Request { $($command_field,)* }.send(sender.as_ref()).await
       }
   };

   // Command with lifetimes, fields, no response
   (@send_fn $command:ident<$($command_lifetime:lifetime),*> { $($command_field:ident : $command_field_ty:ty),* }) => {
       pub async fn send<$($command_lifetime),*, S: AsRef<super::Sender>>(
           sender: S,
           $($command_field: $command_field_ty,)*
       ) -> anyhow::Result<()> {
           Request { $($command_field,)* }.send(sender.as_ref()).await
       }
   };

   // Command with fields and structured response
   (@send_fn $command:ident { $($command_field:ident : $command_field_ty:ty),* } -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       pub async fn send<S: AsRef<super::Sender>>(
           sender: S,
           $($command_field: $command_field_ty,)*
       ) -> anyhow::Result<Response> {
           Request { $($command_field,)* }.send(sender.as_ref()).await
       }
   };

   // Command with fields and plain return
   (@send_fn $command:ident { $($command_field:ident : $command_field_ty:ty),* } return $plain_reply:ty) => {
       pub async fn send<S: AsRef<super::Sender>>(
           sender: S,
           $($command_field: $command_field_ty,)*
       ) -> anyhow::Result<$plain_reply> {
           Request { $($command_field,)* }.send(sender.as_ref()).await
       }
   };

   // Command with fields, no response
   (@send_fn $command:ident { $($command_field:ident : $command_field_ty:ty),* }) => {
       pub async fn send<S: AsRef<super::Sender>>(
           sender: S,
           $($command_field: $command_field_ty,)*
       ) -> anyhow::Result<()> {
           Request { $($command_field,)* }.send(sender.as_ref()).await
       }
   };

   // Command with no fields and structured response
   (@send_fn $command:ident -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       pub async fn send<S: AsRef<super::Sender>>(
           sender: S,
       ) -> anyhow::Result<Response> {
           Request.send(sender.as_ref()).await
       }
   };

   // Command with no fields and plain return
   (@send_fn $command:ident return $plain_reply:ty) => {
       pub async fn send<S: AsRef<super::Sender>>(
           sender: S,
       ) -> anyhow::Result<$plain_reply> {
           Request.send(sender.as_ref()).await
       }
   };

   // Command with no fields, no response
   (@send_fn $command:ident) => {
       pub async fn send<S: AsRef<super::Sender>>(
           sender: S,
       ) -> anyhow::Result<()> {
           Request.send(sender.as_ref()).await
       }
   };

   /* helper: generate convenience methods on Sender */
   // Command with lifetimes, tuple struct, and structured response
   (@sender_method $command:ident<$($command_lifetime:lifetime),*> ( $tuple_ty:ty ) -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       pub async fn $command<$($command_lifetime),*>(&self, arg: $tuple_ty) -> anyhow::Result<$command::Response> {
           self.send($command::Request(arg)).await
       }
   };

   // Command with lifetimes, tuple struct, and plain return
   (@sender_method $command:ident<$($command_lifetime:lifetime),*> ( $tuple_ty:ty ) return $plain_reply:ty) => {
       pub async fn $command<$($command_lifetime),*>(&self, arg: $tuple_ty) -> anyhow::Result<$plain_reply> {
           self.send($command::Request(arg)).await
       }
   };

   // Command with lifetimes, tuple struct, no response
   (@sender_method $command:ident<$($command_lifetime:lifetime),*> ( $tuple_ty:ty )) => {
       pub async fn $command<$($command_lifetime),*>(&self, arg: $tuple_ty) -> anyhow::Result<()> {
           self.send($command::Request(arg)).await
       }
   };

   // Command with tuple struct and structured response
   (@sender_method $command:ident ( $tuple_ty:ty ) -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       pub async fn $command(&self, arg: $tuple_ty) -> anyhow::Result<$command::Response> {
           self.send($command::Request(arg)).await
       }
   };

   // Command with tuple struct and plain return
   (@sender_method $command:ident ( $tuple_ty:ty ) return $plain_reply:ty) => {
       pub async fn $command(&self, arg: $tuple_ty) -> anyhow::Result<$plain_reply> {
           self.send($command::Request(arg)).await
       }
   };

   // Command with tuple struct, no response
   (@sender_method $command:ident ( $tuple_ty:ty )) => {
       pub async fn $command(&self, arg: $tuple_ty) -> anyhow::Result<()> {
           self.send($command::Request(arg)).await
       }
   };

   // Command with lifetimes, fields, and structured response
   (@sender_method $command:ident<$($command_lifetime:lifetime),*> { $($command_field:ident : $command_field_ty:ty),* } -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       pub async fn $command<$($command_lifetime),*>(&self, $($command_field: $command_field_ty,)*) -> anyhow::Result<$command::Response> {
           self.send($command::Request { $($command_field,)* }).await
       }
   };

   // Command with lifetimes, fields, and plain return
   (@sender_method $command:ident<$($command_lifetime:lifetime),*> { $($command_field:ident : $command_field_ty:ty),* } return $plain_reply:ty) => {
       pub async fn $command<$($command_lifetime),*>(&self, $($command_field: $command_field_ty,)*) -> anyhow::Result<$plain_reply> {
           self.send($command::Request { $($command_field,)* }).await
       }
   };

   // Command with lifetimes, fields, no response
   (@sender_method $command:ident<$($command_lifetime:lifetime),*> { $($command_field:ident : $command_field_ty:ty),* }) => {
       pub async fn $command<$($command_lifetime),*>(&self, $($command_field: $command_field_ty,)*) -> anyhow::Result<()> {
           self.send($command::Request { $($command_field,)* }).await
       }
   };

   // Command with fields and structured response
   (@sender_method $command:ident { $($command_field:ident : $command_field_ty:ty),* } -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       pub async fn $command(&self, $($command_field: $command_field_ty,)*) -> anyhow::Result<$command::Response> {
           self.send($command::Request { $($command_field,)* }).await
       }
   };

   // Command with fields and plain return
   (@sender_method $command:ident { $($command_field:ident : $command_field_ty:ty),* } return $plain_reply:ty) => {
       pub async fn $command(&self, $($command_field: $command_field_ty,)*) -> anyhow::Result<$plain_reply> {
           self.send($command::Request { $($command_field,)* }).await
       }
   };

   // Command with fields, no response
   (@sender_method $command:ident { $($command_field:ident : $command_field_ty:ty),* }) => {
       pub async fn $command(&self, $($command_field: $command_field_ty,)*) -> anyhow::Result<()> {
           self.send($command::Request { $($command_field,)* }).await
       }
   };

   // Command with no fields and structured response
   (@sender_method $command:ident -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       pub async fn $command(&self) -> anyhow::Result<$command::Response> {
           self.send($command::Request).await
       }
   };

   // Command with no fields and plain return
   (@sender_method $command:ident return $plain_reply:ty) => {
       pub async fn $command(&self) -> anyhow::Result<$plain_reply> {
           self.send($command::Request).await
       }
   };

   // Command with no fields, no response
   (@sender_method $command:ident) => {
       pub async fn $command(&self) -> anyhow::Result<()> {
           self.send($command::Request).await
       }
   };

   /* helper: choose reply type (Response type, plain type, or () when absent) */
   (@reply_ty $command:ident -> { $($reply_field:ident : $reply_field_ty:ty),* }) => { $command::Response };
   (@reply_ty $command:ident return $plain_reply:ty) => { $plain_reply };
   (@reply_ty $command:ident) => { () };

   /* helper: determine if command has response */
   (@has_response -> { $($reply_field:ident : $reply_field_ty:ty),* }) => { true };
   (@has_response return $plain_reply:ty) => { true };
   (@has_response) => { false };

   /* helper: handler function definitions */
   // Command with lifetimes, tuple struct, and structured response
   (@handler_fn $command:ident<$($command_lifetime:lifetime),*> ( $tuple_ty:ty ) -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       fn $command<$($command_lifetime),*>(
           &self,
           arg: $tuple_ty,
       ) -> impl std::future::Future<Output = anyhow::Result<$command::Response>> + Send + Sync;
   };

   // Command with lifetimes, tuple struct, and plain return
   (@handler_fn $command:ident<$($command_lifetime:lifetime),*> ( $tuple_ty:ty ) return $plain_reply:ty) => {
       fn $command<$($command_lifetime),*>(
           &self,
           arg: $tuple_ty,
       ) -> impl std::future::Future<Output = anyhow::Result<$plain_reply>> + Send + Sync;
   };

   // Command with lifetimes, tuple struct, no response
   (@handler_fn $command:ident<$($command_lifetime:lifetime),*> ( $tuple_ty:ty )) => {
       fn $command<$($command_lifetime),*>(
           &self,
           arg: $tuple_ty,
       ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send + Sync;
   };

   // Command with tuple struct and structured response
   (@handler_fn $command:ident ( $tuple_ty:ty ) -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       fn $command(
           &self,
           arg: $tuple_ty,
       ) -> impl std::future::Future<Output = anyhow::Result<$command::Response>> + Send + Sync;
   };

   // Command with tuple struct and plain return
   (@handler_fn $command:ident ( $tuple_ty:ty ) return $plain_reply:ty) => {
       fn $command(
           &self,
           arg: $tuple_ty,
       ) -> impl std::future::Future<Output = anyhow::Result<$plain_reply>> + Send + Sync;
   };

   // Command with tuple struct, no response
   (@handler_fn $command:ident ( $tuple_ty:ty )) => {
       fn $command(
           &self,
           arg: $tuple_ty,
       ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send + Sync;
   };

   // Command with lifetimes, fields, and structured response
   (@handler_fn $command:ident<$($command_lifetime:lifetime),*> { $($command_field:ident : $command_field_ty:ty),* } -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       fn $command<$($command_lifetime),*>(
           &self,
           $($command_field: $command_field_ty,)*
       ) -> impl std::future::Future<Output = anyhow::Result<$command::Response>> + Send + Sync;
   };

   // Command with lifetimes, fields, and plain return
   (@handler_fn $command:ident<$($command_lifetime:lifetime),*> { $($command_field:ident : $command_field_ty:ty),* } return $plain_reply:ty) => {
       fn $command<$($command_lifetime),*>(
           &self,
           $($command_field: $command_field_ty,)*
       ) -> impl std::future::Future<Output = anyhow::Result<$plain_reply>> + Send + Sync;
   };

   // Command with lifetimes, fields, no response
   (@handler_fn $command:ident<$($command_lifetime:lifetime),*> { $($command_field:ident : $command_field_ty:ty),* }) => {
       fn $command<$($command_lifetime),*>(
           &self,
           $($command_field: $command_field_ty,)*
       ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send + Sync;
   };

   // Command with fields and structured response
   (@handler_fn $command:ident { $($command_field:ident : $command_field_ty:ty),* } -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
       fn $command(
           &self,
           $($command_field: $command_field_ty,)*
       ) -> impl std::future::Future<Output = anyhow::Result<$command::Response>> + Send + Sync;
   };

   // Command with fields and plain return
   (@handler_fn $command:ident { $($command_field:ident : $command_field_ty:ty),* } return $plain_reply:ty) => {
       fn $command(
           &self,
           $($command_field: $command_field_ty,)*
       ) -> impl std::future::Future<Output = anyhow::Result<$plain_reply>> + Send + Sync;
   };

   // Command with fields, no response
   (@handler_fn $command:ident { $($command_field:ident : $command_field_ty:ty),* }) => {
       fn $command(
           &self,
           $($command_field: $command_field_ty,)*
       ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send + Sync;
    };

    // Command with no fields and structured response
    (@handler_fn $command:ident -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
        fn $command(
            &self,
        ) -> impl std::future::Future<Output = anyhow::Result<$command::Response>> + Send + Sync;
    };

    // Command with no fields and plain return
    (@handler_fn $command:ident return $plain_reply:ty) => {
        fn $command(
            &self,
        ) -> impl std::future::Future<Output = anyhow::Result<$plain_reply>> + Send + Sync;
    };

    // Command with no fields, no response
    (@handler_fn $command:ident) => {
        fn $command(
            &self,
        ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send + Sync;
    };

    /* helper: handler body implementation */
    // Unit command (no fields) with structured response
    (@handler_body $handler:ident, $request:ident, $command:ident -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
        {
            let response = $handler.$command().await?;
            Ok(Some($crate::rpc::bincode::serialize(&response)?))
        }
    };

    // Unit command (no fields) with plain return
    (@handler_body $handler:ident, $request:ident, $command:ident return $plain_reply:ty) => {
        {
            let response = $handler.$command().await?;
            Ok(Some($crate::rpc::bincode::serialize(&response)?))
        }
    };

    // Unit command (no fields) with no response
    (@handler_body $handler:ident, $request:ident, $command:ident) => {
        {
            $handler.$command().await?;
            Ok(None)
        }
    };

    // Command with tuple struct and structured response
    (@handler_body $handler:ident, $request:ident, $command:ident ( $tuple_ty:ty ) -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
        {
            let response = $handler.$command($request.0).await?;
            Ok(Some($crate::rpc::bincode::serialize(&response)?))
        }
    };

    // Command with tuple struct and plain return
    (@handler_body $handler:ident, $request:ident, $command:ident ( $tuple_ty:ty ) return $plain_reply:ty) => {
        {
            let response = $handler.$command($request.0).await?;
            Ok(Some($crate::rpc::bincode::serialize(&response)?))
        }
    };

    // Command with tuple struct and no response
    (@handler_body $handler:ident, $request:ident, $command:ident ( $tuple_ty:ty )) => {
        {
            $handler.$command($request.0).await?;
            Ok(None)
        }
    };

    // Command with named fields and structured response
    (@handler_body $handler:ident, $request:ident, $command:ident { $($command_field:ident : $command_field_ty:ty),* } -> { $($reply_field:ident : $reply_field_ty:ty),* }) => {
        {
            let response = $handler.$command($($request.$command_field,)*).await?;
            Ok(Some($crate::rpc::bincode::serialize(&response)?))
        }
    };

    // Command with named fields and plain return
    (@handler_body $handler:ident, $request:ident, $command:ident { $($command_field:ident : $command_field_ty:ty),* } return $plain_reply:ty) => {
        {
            let response = $handler.$command($($request.$command_field,)*).await?;
            Ok(Some($crate::rpc::bincode::serialize(&response)?))
        }
    };

    // Command with named fields and no response
    (@handler_body $handler:ident, $request:ident, $command:ident { $($command_field:ident : $command_field_ty:ty),* }) => {
        {
            $handler.$command($($request.$command_field,)*).await?;
            Ok(None)
        }
    };
  }

pub use protocol;
